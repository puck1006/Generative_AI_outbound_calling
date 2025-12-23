import websockets
import inspect
import sys

print(f"Python version: {sys.version}")
print(f"Websockets version: {websockets.__version__}")
print(f"Websockets file: {websockets.__file__}")

try:
    sig = inspect.signature(websockets.connect)
    print(f"websockets.connect signature: {sig}")
except Exception as e:
    print(f"Could not get signature: {e}")

print("\nDocstring:")
print(websockets.connect.__doc__)
