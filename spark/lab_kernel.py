"""Run Python cells with the Java gateway supplied by spark-submit."""
import platform

# Resolve platform information before IPython and the debugger start threads.
# Otherwise platform.processor() may fork uname from a multithreaded process.
platform.platform()

from ipykernel.kernelapp import IPKernelApp

IPKernelApp.launch_instance()
