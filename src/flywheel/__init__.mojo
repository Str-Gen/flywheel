"""Ordered batches and bounded file windows for CPUs and accelerators."""
from .source import DeviceConsumer, DeviceWindow, FileWindows, Window
from .host import HostCopy, HostWindow
from .link import DeviceLink
from .method import LinkMethod, ReadMethod, TransferKind
from .batch import Batch, BatchReader, BatchStats, Sample, SampleInfo
from .feed import BatchFeed, DeviceBatch
