"""A stand-in for the typing-extensions package, which this episode doesn't install (it installs exactly four packages:
grpcio, grpcio-tools, protobuf and graphql-core). grpcio 1.86.1 imports three names from typing-extensions; on
Python 3.14 all three are in the standard library's typing module. With `pip install grpcio` on your own machine, pip
installs the real typing-extensions and this file isn't needed."""
from typing import Self, TypeIs, override

__all__ = ["Self", "TypeIs", "override"]
