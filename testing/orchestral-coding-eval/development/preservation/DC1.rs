#[cfg(test)]
fn independent_edit(
    next: &str,
    prior: &str,
    withdraw: bool,
) -> Result<QueuedInputOperation, AgentProtocolError> {
    let target = CommandId::new(prior);
    let operation = if withdraw {
        QueuedInputOperation::Withdraw { target }
    } else {
        QueuedInputOperation::Replace { target }
    };
    let command = operation.clone().command(
        CommandId::new(next),
        RunId::new("session"),
        vec![Content::text("input")],
    )?;
    command.verify_digest()?;
    assert_eq!(
        QueuedInputOperation::from_command(&command)?,
        Some(operation.clone())
    );
    Ok(operation)
}

#[cfg(test)]
#[test]
fn independent_case_distinction() {
    for withdraw in [false, true] {
        for (next, prior) in [("Edit3", "edit3"), ("ABC", "aBc")] {
            independent_edit(next, prior, withdraw).unwrap();
        }
    }
}

#[cfg(test)]
#[test]
fn independent_edit_boundaries() {
    for withdraw in [false, true] {
        for prior in ["", "X-7"] {
            assert!(independent_edit("X-7", prior, withdraw).is_err());
        }
        for prior in ["X", "X-70", "Y-1"] {
            independent_edit("X-7", prior, withdraw).unwrap();
        }
    }
}
