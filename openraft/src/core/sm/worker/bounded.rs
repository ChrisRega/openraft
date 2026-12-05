use std::num::NonZeroU64;

use super::Worker;
use crate::RaftLogReader;
use crate::RaftTypeConfig;
use crate::StorageError;
use crate::async_runtime::MpscReceiver;
use crate::async_runtime::MpscSender;
use crate::core::ApplyResult;
use crate::core::notification::Notification;
use crate::core::sm::Command;
use crate::core::sm::CommandResult;
use crate::core::sm::Response;
use crate::core::sm::command_receiver::CommandReceiver;
use crate::entry::RaftEntry;
use crate::errors::StorageIOResult;
use crate::storage::RaftStateMachine;
use crate::storage::v2::entry_responder::EntryResponderBuilder;
use crate::type_config::TypeConfigExt;

impl<C, SM> Worker<C, SM>
where
    C: RaftTypeConfig,
    SM: RaftStateMachine<C>,
{
    /// Read and apply one whole-entry prefix at a time, without speculative reads.
    pub(super) async fn bounded_loop<LR>(
        mut self,
        mut reader: LR,
        mut commands: CommandReceiver<C, SM>,
        limit: NonZeroU64,
    ) -> Result<(), StorageError<C>>
    where
        LR: RaftLogReader<C>,
    {
        while let Some(command) = commands.recv().await {
            let Command::Apply {
                first,
                last,
                client_resp_channels,
            } = command
            else {
                self.run_command(command).await?;
                continue;
            };
            let mut responders = client_resp_channels.into_iter().peekable();
            let mut start = first.index();
            let end = last.index() + 1;
            while start < end {
                let stop = start.saturating_add(limit.get()).min(end);
                let entries = reader.limited_get_log_entries(start, stop).await.sto_read_logs()?;
                let mut next = start;
                for entry in &entries {
                    if entry.index() != next || next >= stop {
                        return Err(StorageError::read_logs(C::err_from_string(format!(
                            "invalid apply prefix at index {next}"
                        ))));
                    }
                    next += 1;
                }
                let Some(tail) = entries.last() else {
                    return Err(StorageError::read_logs(C::err_from_string(format!(
                        "empty apply prefix at index {start}"
                    ))));
                };
                let last_applied = tail.log_id();
                let mut consumed = start;
                let items = entries.into_iter().map(|entry| {
                    consumed = entry.index() + 1;
                    let responder = if responders.peek().map(|(index, _)| *index) == Some(entry.index()) {
                        responders.next().map(|(_, r)| r)
                    } else {
                        None
                    };
                    Ok(EntryResponderBuilder { entry, responder }.into_parts())
                });
                self.state_machine.apply(futures_util::stream::iter(items)).await.sto_apply(last_applied.clone())?;
                if consumed != next {
                    return Err(StorageError::apply(
                        last_applied,
                        C::err_from_string(format!(
                            "apply returned before consuming index {consumed} through {}",
                            next - 1
                        )),
                    ));
                }
                let result = ApplyResult {
                    since: start,
                    end: next,
                    last_applied,
                };
                self.resp_tx.send(Notification::sm(CommandResult::new(Ok(Response::Apply(result))))).await.ok();
                start = next;
            }
        }
        Ok(())
    }
}
