//! A test that fails with a named error, for the "check test runner names a failed test's error"
//! case: the test runner must print the error's name in the build runner's mode
//! (tools/checks/test_runner_output.zig).

test "returns a named error" {
    return error.NamedByTheRunner;
}
