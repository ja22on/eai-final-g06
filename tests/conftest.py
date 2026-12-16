import importlib
import os
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def load_app_modules(app_dir_name: str, module_names: list[str]):
    """
    Safely import modules from either 'app-a' or 'app-b' without sys.modules
    collisions when pytest collects tests from both apps in one session.
    """
    app_path = os.path.join(ROOT, app_dir_name)
    other_path = os.path.join(ROOT, "app-b" if app_dir_name == "app-a" else "app-a")

    while other_path in sys.path:
        sys.path.remove(other_path)
    if app_path not in sys.path:
        sys.path.insert(0, app_path)

    shared_names = [
        "database",
        "models",
        "auth",
        "stock_pb2",
        "stock_pb2_grpc",
        "grpc_client",
        "grpc_server",
        "main",
        "worker",
        "worker.rabbit_consumer",
        "worker.kafka_dispatcher",
        "worker.dispatcher",
        "worker.kafka_consumer",
    ]
    for name in shared_names:
        sys.modules.pop(name, None)

    loaded = {}
    for mod in module_names:
        loaded[mod] = importlib.import_module(mod)
    return loaded
