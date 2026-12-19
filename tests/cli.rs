// SPDX-License-Identifier: GPL-3.0-or-later
#![forbid(unsafe_code)]

use std::process::Command;

#[test]
fn cli_runs_cleanly_on_help_or_default() {
    // Arrange
    let bin = env!("CARGO_BIN_EXE_sigmaos-dbus");

    // Act
    let out = Command::new(bin).arg("--help").output().expect("spawn");

    // Assert
    assert!(out.status.success() || out.status.code() == Some(2));
    assert!(!out.stdout.is_empty() || !out.stderr.is_empty());
}
