"""Transport choices for file reads and device links, and their outcome."""


enum ReadMethod(Equatable, ImplicitlyCopyable, Writable):
    """The read policy for `FileWindows` or `BatchReader`."""

    case auto
    """Selects a method at runtime and allows fallback."""
    case mmap
    """Reads through a private file mapping. Keep the file stable."""
    case pread
    """Uses synchronous positioned reads through the page cache."""
    case uring
    """Requires buffered reads through a Linux io_uring queue."""
    case direct
    """Requires Linux io_uring and a file opened with `O_DIRECT`."""

    @staticmethod
    def parse(name: StringSpan) raises -> Self:
        """Parses a read method by name.

        Args:
            name: One of `auto`, `mmap`, `pread`, `uring` or `direct`.

        Returns:
            The requested policy, without testing platform support.

        Raises:
            Error: If the name does not match a method.
        """
        match name:
            case "auto":
                return .auto
            case "mmap":
                return .mmap
            case "pread":
                return .pread
            case "uring":
                return .uring
            case "direct":
                return .direct
            case _:
                raise Error(
                    t"Unknown read method '{name}'. Choose auto, mmap, pread,"
                    t" uring or direct"
                )

    def write_to(self, mut writer: Some[Writer]):
        """Writes the lowercase name accepted by `ReadMethod.parse`.

        Args:
            writer: The destination for the name.
        """
        match self:
            case .auto:
                writer.write("auto")
            case .mmap:
                writer.write("mmap")
            case .pread:
                writer.write("pread")
            case .uring:
                writer.write("uring")
            case .direct:
                writer.write("direct")


enum LinkMethod(Equatable, ImplicitlyCopyable, Writable):
    """The transport policy for `DeviceLink`."""

    case auto
    """Prefers bidirectional peer access when both devices support it."""
    case peer
    """Requires bidirectional peer access."""
    case staged
    """Routes transfers through bounded host storage."""

    @staticmethod
    def parse(name: StringSpan) raises -> Self:
        """Parses a transport policy by name.

        Args:
            name: One of `auto`, `peer` or `staged`.

        Returns:
            The requested policy, without testing the device pair.

        Raises:
            Error: If the name does not match a transport.
        """
        match name:
            case "auto":
                return .auto
            case "peer":
                return .peer
            case "staged":
                return .staged
            case _:
                raise Error(
                    t"Unknown link method '{name}'. Choose auto, peer or staged"
                )

    def write_to(self, mut writer: Some[Writer]):
        """Writes the lowercase name accepted by `LinkMethod.parse`.

        Args:
            writer: The destination for the name.
        """
        match self:
            case .auto:
                writer.write("auto")
            case .peer:
                writer.write("peer")
            case .staged:
                writer.write("staged")


enum TransferKind(Equatable, ImplicitlyCopyable, Writable):
    """How window bytes reach the attached device."""

    case host
    """No device is attached."""
    case shared
    """The device reads the host pages in place."""
    case pinned
    """The device receives a copy from registered host pages."""
    case pageable
    """The device receives a copy from unregistered host pages."""

    def write_to(self, mut writer: Some[Writer]):
        """Writes the lowercase name of the active transfer path.

        Args:
            writer: The destination for the name.
        """
        match self:
            case .host:
                writer.write("host")
            case .shared:
                writer.write("shared")
            case .pinned:
                writer.write("pinned")
            case .pageable:
                writer.write("pageable")
