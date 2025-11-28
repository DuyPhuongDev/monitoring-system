import time
import grpc
import argparse
import threading
import subprocess
import shlex
from queue import Queue, Empty

import monitor_pb2
import monitor_pb2_grpc
from etcd_client import (
    config_data,
    config_lock,
    send_heartbeat,
    start_config_watcher,
    HOSTNAME
)
from collect_metrics import collect_metrics
from plugin_manager import PluginManager

# Plugin Manager global
plugin_manager = PluginManager()

def reload_plugins():
    """
    Reload plugins từ config hiện tại
    """
    with config_lock:
        plugin_configs = {"plugins": config_data.get("plugins", [])}
    plugin_manager.load_plugins(plugin_configs)

def metrics_sender(outgoing_queue: Queue, stop_event: threading.Event):
    """
    Thread: thu thập và gửi metrics (push vào outgoing_queue)
    """
    reload_plugins()
    last_plugin_config = None

    while not stop_event.is_set():
        try:
            with config_lock:
                interval = config_data.get("interval", 5)
                metrics_to_collect = config_data.get("metrics", [])
                current_plugin_config = config_data.get("plugins", [])

            if current_plugin_config != last_plugin_config:
                print("[AGENT] Plugin configuration changed, reloading...")
                reload_plugins()
                last_plugin_config = current_plugin_config

            # Thu thập metrics
            print("[AGENT] Collecting metrics...")
            print(f"[AGENT] Metrics to collect: {metrics_to_collect}")
            timestamp, metrics_dict = collect_metrics(metrics_to_collect)
            data = {
                'timestamp': timestamp,
                'hostname': HOSTNAME,
                'metrics': metrics_dict
            }
            print(f"[AGENT] Collected data: {data}")
            processed_data = plugin_manager.process_data(data)
            if processed_data is None:
                print("[AGENT] Data filtered by plugins, skipping send")
                time.sleep(interval)
                continue
            print(f"[AGENT] Processed metrics after plugins: {processed_data['metrics']}")
            metrics_list = [
                monitor_pb2.MonitoringData(
                    time=processed_data['timestamp'],
                    hostname=processed_data['hostname'],
                    metric=k,
                    value=v
                )
                for k, v in processed_data['metrics'].items()
            ]

            msg = monitor_pb2.CommandResponse(
                hostname=HOSTNAME,
                type="metrics",
                metrics=metrics_list
            )

            outgoing_queue.put(msg)
        except Exception as e:
            print("[AGENT] Exception in metrics_sender:", e)
        # interval sleep (check stop_event periodically)
        for _ in range(max(1, int((config_data.get("interval", 5))))):
            if stop_event.is_set():
                break
            time.sleep(1)


def outgoing_generator(outgoing_queue: Queue, stop_event: threading.Event):
    """
    Generator được truyền vào stub.CommandStream(...)
    Nó sẽ yield message khi có item trong queue.
    """
    while not stop_event.is_set():
        try:
            msg = outgoing_queue.get(timeout=1)
            # Ensure we yield the protobuf message
            yield msg
        except Empty:
            continue
        except Exception as e:
            print("[AGENT] outgoing_generator error:", e)
            break

def response_handler(response_stream, outgoing_queue: Queue, stop_event: threading.Event):
    """
    Thread: nhận CommandRequest từ server, thực thi và push CommandResponse vào queue.
    """
    try:
        for cmd in response_stream:
            if stop_event.is_set():
                break

            # Defensive checks
            print(f"[SERVER COMMAND] Received: {repr(cmd)}")
            cmd_id = cmd.command_id if hasattr(cmd, "command_id") else ""
            raw_command = getattr(cmd, "command", "")

            if raw_command is None or raw_command == "":
                print(f"[SERVER COMMAND] Empty command (id={cmd_id}), skipping.")
                # Still respond that nothing was done? (optional)
                continue

            # Ensure command is string
            if not isinstance(raw_command, str):
                try:
                    raw_command = str(raw_command)
                except Exception:
                    raw_command = ""

            try:
                args = shlex.split(raw_command)
            except Exception as e:
                print(f"[SERVER COMMAND] shlex.split failed for command={raw_command}: {e}")
                # enqueue error response
                outgoing_queue.put(monitor_pb2.CommandResponse(
                    hostname=HOSTNAME,
                    type="command_result",
                    command_id=cmd_id,
                    exit_code=1,
                    output=f"shlex.split error: {e}"
                ))
                continue

            if len(args) == 0:
                print(f"[SERVER COMMAND] No args parsed from command: {raw_command}")
                outgoing_queue.put(monitor_pb2.CommandResponse(
                    hostname=HOSTNAME,
                    type="command_result",
                    command_id=cmd_id,
                    exit_code=1,
                    output="No command to execute after parsing."
                ))
                continue

            print(f"[SERVER COMMAND] Executing: {args}")
            try:
                result = subprocess.run(
                    args,
                    capture_output=True,
                    text=True
                )
                stdout = result.stdout.strip() if result.stdout else ""
                stderr = result.stderr.strip() if result.stderr else ""
                exit_code = result.returncode

                output_text = stdout if stdout else (stderr if stderr else "")
                # Limit output size if needed (optional)
                outgoing_queue.put(monitor_pb2.CommandResponse(
                    hostname=HOSTNAME,
                    type="command_result",
                    command_id=cmd_id,
                    exit_code=exit_code,
                    output=output_text
                ))

                print(f"[SERVER COMMAND] Command output: {output_text} (exit code: {exit_code})")
            except Exception as e:
                print(f"[SERVER COMMAND] Exception running command {raw_command}: {e}")
                outgoing_queue.put(monitor_pb2.CommandResponse(
                    hostname=HOSTNAME,
                    type="command_result",
                    command_id=cmd_id,
                    exit_code=2,
                    output=f"Execution error: {e}"
                ))
    except grpc.RpcError as e:
        print(f"[AGENT] response_handler stream closed: {e.code()} - {e.details()}")
    except Exception as e:
        print("[AGENT] response_handler exception:", e)

def run_client(stub):
    """
    Tạo các thread sender/receiver và quản lý outgoing queue.
    """
    outgoing_queue = Queue()
    stop_event = threading.Event()

    # Start metrics sender thread
    metrics_thread = threading.Thread(target=metrics_sender, args=(outgoing_queue, stop_event), daemon=True)
    metrics_thread.start()
    print("[AGENT] Metrics sender thread started")

    # Start the bidi stream: give outgoing_generator as request iterator
    response_stream = stub.CommandStream(outgoing_generator(outgoing_queue, stop_event))
    print("[AGENT] CommandStream opened")

    # Start receiver thread to process incoming server commands
    receiver_thread = threading.Thread(target=response_handler, args=(response_stream, outgoing_queue, stop_event), daemon=True)
    receiver_thread.start()
    print("[AGENT] Response handler thread started")

    try:
        # Main thread: wait until interrupted. Could also join threads.
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        print("[AGENT] Interrupted by user, shutting down...")
    finally:
        stop_event.set()
        # Give threads a moment to finish
        metrics_thread.join(timeout=2)
        receiver_thread.join(timeout=2)
        print("[AGENT] run_client exiting")

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--host", default="localhost", help="gRPC server host")
    parser.add_argument("--port", default=50051, type=int, help="gRPC server port")
    args = parser.parse_args()

    server_addr = f"{args.host}:{args.port}"
    print(f"[AGENT] Hostname: {HOSTNAME}")
    print(f"[AGENT] Connecting to {server_addr}")

    # Start heartbeat thread
    threading.Thread(target=send_heartbeat, daemon=True).start()
    print("[AGENT] Heartbeat thread started")

    # Start config watcher thread
    start_config_watcher()
    print("[AGENT] Config watcher thread started")

    try:
        with grpc.insecure_channel(server_addr) as channel:
            stub = monitor_pb2_grpc.MonitoringServiceStub(channel)
            run_client(stub)
    except KeyboardInterrupt:
        print("[AGENT] Interrupted by user")
    except Exception as e:
        print("[AGENT] Exception in main:", e)
    finally:
        plugin_manager.finalize_all()
        print("[AGENT] Shutdown complete")

if __name__ == "__main__":
    main()
