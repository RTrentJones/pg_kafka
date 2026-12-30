//! Settings set transaction-locally around one piece of work and put back as they were
//! after it, whatever the work returned.
//!
//! A `set_config(.., true)` lasts until the transaction (or the subtransaction that made
//! it) ends, not until the statement does. A caller that sets planner settings for one
//! statement must therefore put them back itself, and must do so on every path out of
//! the work: a Rust `Err` that skips the restore is not a Postgres error, so nothing rolls
//! the settings back, and a caller that handles the `Err` (DescribeGroups and DeleteGroups
//! turn it into per-group error codes; the request's subtransaction then commits) would
//! leave every later statement of the group-commit batch planned under them. A Postgres
//! ERROR raised inside the work does not reach the restore either; it aborts the
//! (sub)transaction, which puts the settings back itself.

use crate::kafka::error::Result;
use pgrx::spi::SpiClient;

/// Set each `(name, value)` transaction-locally, reading the old values first; returns
/// them (`saved`, in the order given) for [`RESTORE_SQL`]. `$1` names, `$2` values.
const SET_SQL: &str = "
    SELECT array_agg(o.old ORDER BY o.i) AS saved,
           count(set_config(o.n, o.v, true))
    FROM (SELECT u.n, u.v, u.i, current_setting(u.n) AS old
          FROM unnest($1::text[], $2::text[]) WITH ORDINALITY AS u(n, v, i)
          OFFSET 0) o";

/// Put back what [`SET_SQL`] read: `$1` names, `$2` the saved values.
const RESTORE_SQL: &str =
    "SELECT count(set_config(u.n, u.v, true)) FROM unnest($1::text[], $2::text[]) AS u(n, v)";

/// Run `work` with `settings` set transaction-locally, and put them back as they were
/// right after it, whether it succeeded or not (see the module documentation). Cost: two
/// statements around `work`.
pub(super) fn with_local_settings<T>(
    client: &mut SpiClient<'_>,
    settings: &[(&str, &str)],
    work: impl FnOnce(&mut SpiClient<'_>) -> Result<T>,
) -> Result<T> {
    let names: Vec<&str> = settings.iter().map(|(n, _)| *n).collect();
    let values: Vec<&str> = settings.iter().map(|(_, v)| *v).collect();
    let saved: Vec<Option<String>> = client
        .update(SET_SQL, Some(1), &[names.clone().into(), values.into()])?
        .first()
        .get_by_name("saved")?
        .unwrap_or_default();
    run_then_restore(client, work, |client| {
        client.update(RESTORE_SQL, Some(1), &[names.into(), saved.into()])?;
        Ok(())
    })
}

/// Run `work`, then `restore` whatever `work` returned; `work`'s error comes first, then
/// `restore`'s. The pure core of [`with_local_settings`].
fn run_then_restore<C: ?Sized, T, E>(
    ctx: &mut C,
    work: impl FnOnce(&mut C) -> std::result::Result<T, E>,
    restore: impl FnOnce(&mut C) -> std::result::Result<(), E>,
) -> std::result::Result<T, E> {
    let result = work(ctx);
    let restored = restore(ctx);
    let value = result?;
    restored?;
    Ok(value)
}

#[cfg(test)]
mod tests {
    use super::run_then_restore;

    /// What the work and the restore did, in order.
    type Log = Vec<&'static str>;

    #[test]
    fn restores_after_work_that_succeeds() {
        let mut log = Log::new();
        let out: Result<i32, &str> = run_then_restore(
            &mut log,
            |l| {
                l.push("work");
                Ok(7)
            },
            |l| {
                l.push("restore");
                Ok(())
            },
        );
        assert_eq!(out, Ok(7));
        assert_eq!(log, ["work", "restore"]);
    }

    /// The finding of the round-18 review: a `?` between setting and restoring skipped
    /// the restore, and a caller that handled the error went on under the settings.
    #[test]
    fn restores_after_work_that_fails() {
        let mut log = Log::new();
        let out: Result<i32, &str> = run_then_restore(
            &mut log,
            |l| {
                l.push("work");
                Err("work failed")
            },
            |l| {
                l.push("restore");
                Ok(())
            },
        );
        assert_eq!(out, Err("work failed"));
        assert_eq!(log, ["work", "restore"]);
    }

    #[test]
    fn a_failed_restore_is_reported() {
        let mut log = Log::new();
        let out: Result<i32, &str> = run_then_restore(
            &mut log,
            |l| {
                l.push("work");
                Ok(7)
            },
            |l| {
                l.push("restore");
                Err("restore failed")
            },
        );
        assert_eq!(out, Err("restore failed"));
        assert_eq!(log, ["work", "restore"]);
    }

    /// Both failed: the work's error is the one returned (it says what went wrong
    /// first), and the restore was still attempted.
    #[test]
    fn the_work_error_wins_over_the_restore_error() {
        let mut log = Log::new();
        let out: Result<i32, &str> = run_then_restore(
            &mut log,
            |l| {
                l.push("work");
                Err("work failed")
            },
            |l| {
                l.push("restore");
                Err("restore failed")
            },
        );
        assert_eq!(out, Err("work failed"));
        assert_eq!(log, ["work", "restore"]);
    }

    /// The work runs exactly once and the restore exactly once.
    #[test]
    fn each_runs_once() {
        let mut calls = (0, 0);
        let _: Result<(), ()> = run_then_restore(
            &mut calls,
            |c| {
                c.0 += 1;
                Err(())
            },
            |c| {
                c.1 += 1;
                Ok(())
            },
        );
        assert_eq!(calls, (1, 1));
    }
}
