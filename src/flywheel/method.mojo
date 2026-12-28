"""Transport choices for file reads and device links, and their outcome."""


enum ReadMethod(Equatable, ImplicitlyCopyable, Writable):
    """How FileWindows reads a file. An open source never reports auto."""

    case auto
    case mmap
    case pread
    case uring
    case direct

    @staticmethod
    def parse(name: StringSpan) raises -> Self:
        """Convert text, such as a command-line argument."""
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
        """Write the name that parse accepts."""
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
    """How DeviceLink moves data between two devices."""

    case auto
    case peer
    case staged

    @staticmethod
    def parse(name: StringSpan) raises -> Self:
        """Convert text, such as a command-line argument."""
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
        """Write the name that parse accepts."""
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
    case shared
    case pinned
    case pageable

    def write_to(self, mut writer: Some[Writer]):
        """Write the plain name, such as pinned."""
        match self:
            case .host:
                writer.write("host")
            case .shared:
                writer.write("shared")
            case .pinned:
                writer.write("pinned")
            case .pageable:
                writer.write("pageable")
