// SPDX-License-Identifier: MIT OR Apache-2.0
//! Runs the contract of the README against every adapter this build has.

#![cfg_attr(not(any(feature = "fjall", feature = "sqlite")), allow(dead_code))]

mod close;
mod conflicts;
mod durability;
mod failures;
mod groups;
mod joined;
mod keyspaces;
mod order;
mod reads;
mod snapshots;
mod sorted;
mod support;

/// Declares each listed test once per adapter; `durable` tests need rows that outlive a handle,
/// and `slow` ones a slow disk.
macro_rules! contract {
    (
        all: [$($module:ident::$all:ident),* $(,)?],
        durable: [$($part:ident::$durable:ident),* $(,)?],
        slow: [$($place:ident::$slow:ident),* $(,)?]
    ) => {
        mod memory {
            $(#[test]
            fn $all() {
                crate::$module::$all(&crate::support::Place::new(commonstorage::DatabaseKind::Memory));
            })*
        }
        #[cfg(feature = "fjall")]
        mod fjall {
            $(#[test]
            fn $all() {
                crate::$module::$all(&crate::support::Place::new(commonstorage::DatabaseKind::Fjall));
            })*
            $(#[test]
            fn $durable() {
                crate::$part::$durable(&crate::support::Place::new(commonstorage::DatabaseKind::Fjall));
            })*
            $(#[test]
            #[ignore = "needs a disk whose syncs take 50 milliseconds or more"]
            fn $slow() {
                crate::$place::$slow(&crate::support::Place::new(commonstorage::DatabaseKind::Fjall));
            })*
        }
        #[cfg(feature = "sqlite")]
        mod sqlite {
            $(#[test]
            fn $all() {
                crate::$module::$all(&crate::support::Place::new(commonstorage::DatabaseKind::Sqlite));
            })*
            $(#[test]
            fn $durable() {
                crate::$part::$durable(&crate::support::Place::new(commonstorage::DatabaseKind::Sqlite));
            })*
            $(#[test]
            #[ignore = "needs a disk whose syncs take 50 milliseconds or more"]
            fn $slow() {
                crate::$place::$slow(&crate::support::Place::new(commonstorage::DatabaseKind::Sqlite));
            })*
        }
    };
}

contract! {
    all: [
        order::keys_sort_bytewise,
        order::ranges_keep_bounds,
        order::long_bounds_work,
        order::prefix_ends_right,
        order::both_ends_meet,
        order::matches_ordered_map,
        order::own_writes_merge,
        order::many_rows_stream,
        order::values_keep_bytes,
        keyspaces::names_are_separate,
        keyspaces::missing_stays_missing,
        keyspaces::later_keyspace_empty,
        keyspaces::clear_removes_rows,
        keyspaces::clear_spares_readers,
        keyspaces::clear_hides_rows,
        keyspaces::upkeep_spares_rows,
        keyspaces::upkeep_changes_nothing,
        keyspaces::foreign_handles_fail,
        snapshots::snapshot_never_changes,
        snapshots::range_outlives_snapshot,
        snapshots::batch_is_atomic,
        snapshots::sequence_rises,
        snapshots::sequence_names_state,
        snapshots::threads_see_whole,
        snapshots::ranges_interleave,
        snapshots::flush_keeps_snapshots,
        snapshots::rows_keep_order,
        conflicts::reads_own_writes,
        conflicts::point_read_conflicts,
        conflicts::absent_read_conflicts,
        conflicts::small_reads_conflict,
        conflicts::first_transaction_conflicts,
        conflicts::many_reads_conflict,
        conflicts::range_read_conflicts,
        conflicts::unread_part_conflicts,
        conflicts::blind_writes_pass,
        conflicts::batch_causes_conflict,
        conflicts::other_keys_pass,
        conflicts::keyspaces_stay_apart,
        conflicts::rollback_leaves_nothing,
        conflicts::read_only_commits,
        conflicts::upkeep_spares_transactions,
        conflicts::same_value_unwritten,
        conflicts::counter_loses_nothing,
        conflicts::write_skew_fails,
        conflicts::transactions_turned_off,
        reads::many_match_single,
        reads::finished_commits_seen,
        reads::open_states_stay,
        reads::hundreds_stay_open,
        groups::waiting_share_sync,
        groups::quick_commits_pass,
        groups::groups_keep_order,
        groups::conflicts_in_group,
        groups::groups_cause_conflicts,
        groups::refusal_beats_conflict,
        groups::failure_reaches_members,
        groups::panic_frees_waiters,
        groups::panic_before_turn,
        groups::sums_never_change,
        joined::counters_add_up,
        joined::empty_members_prepared,
        joined::refused_leave_nothing,
        joined::view_shows_earlier,
        joined::late_reads_conflict,
        joined::wrong_members_fail,
        joined::members_share_commit,
        joined::strongest_durability_counts,
        joined::full_disk_undone,
        joined::unknown_outcome_shared,
        joined::joined_causes_conflicts,
        joined::nothing_comes_between,
        joined::counters_beside_commits,
        joined::joined_matches_single,
        failures::failed_commit_refuses,
        failures::failed_sync_refuses,
        failures::invalid_rows_fail,
        failures::conflict_refuses_nothing,
        close::closed_handles_fail,
        sorted::sorted_keep_order,
        sorted::sorted_cause_conflicts,
        sorted::wrong_rows_fail,
        sorted::sorted_beside_commits,
    ],
    durable: [
        durability::rows_survive_reopen,
        durability::buffer_survives_crash,
        durability::sequence_survives_reopen,
        durability::sequence_survives_crash,
        durability::sequence_can_start,
        durability::idle_sync_skipped,
        durability::torn_log_prefix,
        joined::torn_joined_whole,
        sorted::sorted_survive_crash,
        sorted::close_awaits_sorted,
        close::close_frees_folder,
        close::close_beside_work,
        close::close_awaits_commit,
        close::refused_can_close,
        failures::second_open_locked,
        failures::range_holds_folder,
        failures::reopen_accepts_writes,
        failures::failed_commit_survives,
        failures::missing_not_created,
        failures::read_only_creates_nothing,
        failures::refused_creates_nothing,
        failures::read_only_refuses,
        failures::folder_is_shared,
        failures::owns_all_files,
        failures::hints_never_fail,
        failures::large_hints_ignored,
        failures::tiny_tables_ignored,
        failures::damage_is_reported,
    ],
    slow: [
        groups::synced_before_visible,
        snapshots::starts_never_wait,
    ]
}
