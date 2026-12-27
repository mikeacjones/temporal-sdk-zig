//! The test program for the examples of README.md and docs/concepts.md. Each file holds the
//! examples of one README area, or of the concepts guide (concepts.zig); `zig build test`
//! compiles and runs them, and `zig build readme` copies their regions into the documents.

test {
    _ = @import("quickstart.zig");
    _ = @import("client.zig");
    _ = @import("workflows.zig");
    _ = @import("activities.zig");
    _ = @import("workers.zig");
    _ = @import("nexus.zig");
    _ = @import("converter.zig");
    _ = @import("testing.zig");
    _ = @import("observability.zig");
    _ = @import("tracing.zig");
    _ = @import("workflowstreams.zig");
    _ = @import("aws_secrets_manager.zig");
    _ = @import("concepts.zig");
}
