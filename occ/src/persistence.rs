//! Ordered preparation and configurable submission workers behind a bounded queue.
//! Persistence workers are reserved from the
//! executor's existing thread budget, rather than added on top of it.
use super::attempt::{Attempt, Effects};
use super::state::{PreparedPublication, ReadSet};
use super::timing::{Clock, PersistenceTimings};
use super::{ExeTask, OccExecutor};
use anyhow::{anyhow, Result};
use codedb::CodeDB;
use crossbeam::channel::bounded;
use parking_lot::{Condvar, Mutex};
use qmdb::tasks::{taskid::join_task_id, TasksManager};
use qmdb::ADS;
use std::panic::{catch_unwind, AssertUnwindSafe};

#[derive(Default)]
struct PreparationOrder {
    next: Mutex<(usize, bool)>,
    ready: Condvar,
}

pub(crate) struct Batch {
    pub index: usize,
    // Keep encoder metadata intact until a persistence worker can consume it.
    pub effects: Vec<Effects>,
    // Reclaim accepted read metadata and rejected speculative results away
    // from the ordered validator. The bounded queue also bounds this garbage.
    pub retired: Vec<(ReadSet, Option<PreparedPublication>, Option<Attempt>)>,
}

impl Batch {
    pub fn new(index: usize, size: usize) -> Self {
        Self {
            index,
            effects: Vec::with_capacity(size),
            retired: Vec::with_capacity(size),
        }
    }

    fn persist<T: ADS>(
        mut self,
        ads: &T,
        code_db: &CodeDB,
        manager: &TasksManager<ExeTask>,
        height: i64,
        enabled: bool,
        timing: &mut PersistenceTimings,
        order: Option<&PreparationOrder>,
    ) -> Result<Self> {
        let total = Clock::start(enabled);
        let index = self.index;
        let task_id = join_task_id(height, index, false);
        // Keep bytecode append and registration FIFO. QMDB submission may then
        // overlap: its updaters already handle out-of-order readiness notifications.
        let mut prepare = || -> Result<()> {
            let code_clock = Clock::start(enabled);
            for (_, _, _, codes, _, _) in &mut self.effects {
                for (address, code) in codes.drain() {
                    code_db.append(&address, code, task_id)?;
                }
            }
            timing.code_ns += code_clock.elapsed_ns();
            let build_clock = Clock::start(enabled);
            let mut task = ExeTask::new(Vec::new());
            // QMDB owns this vector until it finishes the task. Allocate it
            // here, rather than on the coordinator; only handoff buffers recycle.
            let changes = self
                .effects
                .iter_mut()
                .map(|effect| {
                    std::mem::replace(
                        &mut effect.0,
                        qmdb::utils::changeset::ChangeSet::new_uninit(),
                    )
                })
                .collect();
            task.set_change_sets(std::sync::Arc::new(changes));
            manager.set_task(index, task);
            let elapsed = build_clock.elapsed_ns();
            timing.task_build_ns += elapsed;
            timing.task_ns += elapsed;
            Ok(())
        };
        if let Some(order) = order {
            let mut next = order.next.lock();
            while next.0 != index && !next.1 {
                order.ready.wait(&mut next);
            }
            if next.1 {
                return Err(anyhow!("OCC persistence preparation cancelled"));
            }
            // Notify every waiter on both ordinary errors and panics, so an
            // incomplete earlier batch cannot strand later workers at the gate.
            let result = catch_unwind(AssertUnwindSafe(prepare))
                .map_err(|_| anyhow!("OCC persistence preparation panicked"))
                .and_then(|result| result);
            if result.is_ok() {
                next.0 += 1;
            } else {
                next.1 = true;
            }
            order.ready.notify_all();
            result?;
        } else {
            prepare()?;
        }
        let task_clock = Clock::start(enabled);
        OccExecutor::submit_registered_task(ads, task_id, enabled.then_some(&mut *timing));
        timing.task_ns += task_clock.elapsed_ns();
        let cleanup_clock = Clock::start(enabled);
        // Clear on the worker, retaining buffer capacity. This also destroys
        // drained code-map allocations and unused encoder hash vectors here.
        self.effects.clear();
        self.retired.clear();
        timing.cleanup_ns += cleanup_clock.elapsed_ns();
        timing.worker_ns += total.elapsed_ns();
        Ok(self)
    }
}

/// Always join every persister, including on errors. Preparation stays FIFO;
/// with multiple workers, readiness submissions may complete out of order.
#[allow(clippy::too_many_arguments)]
pub(crate) fn run<T: ADS, R>(
    ads: &T,
    code_db: &CodeDB,
    manager: &TasksManager<ExeTask>,
    height: i64,
    workers: usize,
    capacity: usize,
    batch_size: usize,
    enabled: bool,
    schedule: impl FnOnce(&mut (dyn FnMut(Batch) -> Result<Batch> + Send)) -> Result<R>,
) -> Result<(R, PersistenceTimings)> {
    if workers == 0 {
        let mut timing = PersistenceTimings::default();
        let result = schedule(&mut |batch| {
            batch.persist(ads, code_db, manager, height, enabled, &mut timing, None)
        })?;
        return Ok((result, timing));
    }
    let order = PreparationOrder::default();
    std::thread::scope(|scope| {
        let (sender, receiver) = bounded::<Batch>(capacity.max(1));
        // Enough buffers for the queue and all active workers, in addition to
        // the coordinator's current batch. Returning a cleared buffer never
        // requires allocating or waiting on the coordinator.
        let pool_size = capacity
            .max(1)
            .checked_add(workers)
            .ok_or_else(|| anyhow!("OCC batch pool size overflow"))?;
        let (recycle_sender, recycle_receiver) = bounded(pool_size);
        for _ in 0..pool_size {
            recycle_sender.send(Batch::new(0, batch_size)).unwrap();
        }
        let mut handles = Vec::with_capacity(workers);
        for index in 0..workers {
            let worker_receiver = receiver.clone();
            let recycle_sender = recycle_sender.clone();
            let order = &order;
            let worker = std::thread::Builder::new()
                .name(if workers == 1 {
                    "occ-persistence".into()
                } else {
                    format!("occ-persist-{index}")
                })
                .spawn_scoped(scope, move || {
                    let mut timing = PersistenceTimings::default();
                    for batch in worker_receiver {
                        let batch = batch.persist(
                            ads,
                            code_db,
                            manager,
                            height,
                            enabled,
                            &mut timing,
                            (workers > 1).then_some(order),
                        )?;
                        // The pool is bounded. Ignore a disconnected/full pool
                        // during teardown rather than blocking worker joins.
                        let _ = recycle_sender.try_send(batch);
                    }
                    Ok::<_, anyhow::Error>(timing)
                });
            match worker {
                Ok(worker) => handles.push(worker),
                Err(error) => {
                    drop(sender);
                    drop(receiver);
                    for handle in handles {
                        let _ = handle.join();
                    }
                    return Err(error.into());
                }
            }
        }
        // A disconnected worker set must disconnect the sender too.
        drop(receiver);
        drop(recycle_sender);
        let mut enqueue_ns = 0;
        let result = schedule(&mut |batch| {
            let clock = Clock::start(enabled);
            let result = sender
                .send(batch)
                .map_err(|_| anyhow!("OCC persistence worker disconnected"))
                .and_then(|_| {
                    recycle_receiver
                        .recv()
                        .map_err(|_| anyhow!("OCC batch recycling disconnected"))
                });
            enqueue_ns += clock.elapsed_ns();
            result
        });
        let drain_clock = Clock::start(enabled);
        drop(sender);
        let mut timing = PersistenceTimings::default();
        let mut failure = None;
        for worker in handles {
            match worker
                .join()
                .map_err(|_| anyhow!("OCC persistence worker panicked"))
                .and_then(|r| r)
            {
                Ok(part) => {
                    timing.worker_ns += part.worker_ns;
                    timing.code_ns += part.code_ns;
                    timing.task_ns += part.task_ns;
                    timing.task_build_ns += part.task_build_ns;
                    timing.prefetch_ns += part.prefetch_ns;
                    timing.updater_ns += part.updater_ns;
                    timing.cleanup_ns += part.cleanup_ns;
                }
                Err(error) => {
                    if failure.is_none() {
                        failure = Some(error);
                    }
                }
            }
        }
        timing.enqueue_ns = enqueue_ns;
        timing.drain_ns = drain_clock.elapsed_ns();
        if let Some(error) = failure {
            return Err(error);
        }
        Ok((result?, timing))
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use exepipe::test_helper::MockADS;
    use qmdb::utils::changeset::ChangeSet;
    use revm::{primitives::Address, state::Bytecode};
    use std::collections::{HashMap, HashSet};

    fn empty_batch(index: usize) -> Batch {
        Batch::new(index, 1)
    }

    #[test]
    fn batch_buffers_recycle_with_bounded_allocations_and_clean_metadata() {
        let temp = tempfile::tempdir().unwrap();
        let code_db = CodeDB::new(temp.path().to_str().unwrap(), -1, 4096, 1024 * 1024);
        for workers in [0, 1, 4] {
            let manager = TasksManager::with_size(100);
            let mut allocations = HashSet::new();
            run(
                &MockADS::new(),
                &code_db,
                &manager,
                1,
                workers,
                2,
                4,
                true,
                |send| {
                    let mut batch = Batch::new(0, 4);
                    for index in 0..100 {
                        assert!(batch.effects.is_empty());
                        assert!(batch.retired.is_empty());
                        assert!(batch.effects.capacity() >= 4);
                        assert!(batch.retired.capacity() >= 4);
                        allocations.insert((
                            batch.effects.as_ptr() as usize,
                            batch.retired.as_ptr() as usize,
                        ));
                        batch.index = index;
                        // Include allocated encoder metadata, even with no bytecode,
                        // so recycling must clear more than the read-set container.
                        batch.effects.push((
                            ChangeSet::new_uninit(),
                            0,
                            0,
                            HashMap::with_capacity(8),
                            vec![[7; 32]],
                            vec![[9; 32]],
                        ));
                        batch.retired.push((ReadSet::new(), None, None));
                        batch = send(batch)?;
                    }
                    Ok(())
                },
            )
            .unwrap();
            assert!(allocations.len() <= if workers == 0 { 1 } else { 2 + workers + 1 });
            for index in 0..100 {
                assert!(manager.task_for_read(index).is_some());
            }
        }
    }

    #[test]
    fn scheduling_errors_still_drain_already_accepted_batches() {
        let temp = tempfile::tempdir().unwrap();
        let code_db = CodeDB::new(temp.path().to_str().unwrap(), -1, 4096, 1024 * 1024);
        for workers in [0, 1, 2, 4] {
            let manager = TasksManager::with_size(9);
            let result: Result<((), _)> = run(
                &MockADS::new(),
                &code_db,
                &manager,
                1,
                workers,
                1,
                1,
                true,
                |send| {
                    let mut batch = empty_batch(0);
                    for index in 0..9 {
                        batch.index = index;
                        if index == 8 {
                            let mut codes = HashMap::new();
                            codes.insert(
                                Address::ZERO,
                                Bytecode::new_raw(vec![0x60, 1, 0x50, 0].into()),
                            );
                            batch.effects.push((
                                ChangeSet::new_uninit(),
                                0,
                                0,
                                codes,
                                Vec::new(),
                                Vec::new(),
                            ));
                        }
                        batch = send(batch)?;
                    }
                    anyhow::bail!("intentional scheduler error")
                },
            );
            assert!(result
                .unwrap_err()
                .to_string()
                .contains("intentional scheduler error"));
            for index in 0..9 {
                assert!(manager.task_for_read(index).is_some());
            }
            assert_eq!(
                code_db.get_byte_code(&Address::ZERO).original_byte_slice(),
                &[0x60, 1, 0x50, 0]
            );
        }
    }

    struct OverlapADS {
        manager: std::sync::Arc<TasksManager<ExeTask>>,
        second_done: (
            crossbeam::channel::Sender<()>,
            crossbeam::channel::Receiver<()>,
        ),
        completed: Mutex<Vec<usize>>,
    }

    impl ADS for OverlapADS {
        fn read_entry(
            &self,
            _: i64,
            _: &[u8],
            _: &[u8],
            _: &mut qmdb::entryfile::readbuf::ReadBuf,
        ) -> i64 {
            0
        }
        fn read_entry_with_uring(
            &self,
            h: i64,
            hash: &[u8],
            key: &[u8],
            buf: &mut qmdb::entryfile::readbuf::ReadBuf,
        ) -> i64 {
            self.read_entry(h, hash, key, buf)
        }
        fn warmup(&self, _: i64, _: &[u8]) {}
        fn add_task(&self, _: i64) {}
        fn fetch_prev_entries(&self, _: i64) {}
        fn insert_extra_data(&self, _: i64, _: String) {}
        fn get_root_hash_of_height(&self, _: i64) -> [u8; 32] {
            [0; 32]
        }
        fn add_task_to_updater(&self, task_id: i64) {
            let (_, index) = qmdb::tasks::taskid::split_task_id(task_id);
            let index = index as usize;
            assert!(self.manager.task_for_read(index).is_some());
            if index == 1 {
                assert!(self.manager.task_for_read(0).is_some());
            }
            if index == 0 {
                self.second_done
                    .1
                    .recv_timeout(std::time::Duration::from_secs(5))
                    .expect("second worker must submit while first is blocked");
            }
            self.completed.lock().push(index);
            if index == 1 {
                self.second_done.0.send(()).unwrap();
            }
        }
    }

    #[test]
    fn concurrent_submission_can_finish_out_of_order_after_registration() {
        let temp = tempfile::tempdir().unwrap();
        let code_db = CodeDB::new(temp.path().to_str().unwrap(), -1, 4096, 1024 * 1024);
        let manager = std::sync::Arc::new(TasksManager::with_size(2));
        let ads = OverlapADS {
            manager: manager.clone(),
            second_done: bounded(1),
            completed: Mutex::new(Vec::new()),
        };
        run(&ads, &code_db, &manager, 1, 2, 1, 1, true, |send| {
            let mut batch = send(empty_batch(0))?;
            batch.index = 1;
            send(batch).map(|_| ())
        })
        .unwrap();
        assert_eq!(*ads.completed.lock(), vec![1, 0]);
    }

    #[test]
    #[cfg(panic = "unwind")]
    fn preparation_failure_cancels_waiting_workers() {
        let temp = tempfile::tempdir().unwrap();
        let code_db = CodeDB::new(temp.path().to_str().unwrap(), -1, 4096, 1024 * 1024);
        let manager = TasksManager::with_size(0);
        let result = run(
            &MockADS::new(),
            &code_db,
            &manager,
            1,
            3,
            1,
            1,
            false,
            |send| {
                for index in 0..10 {
                    send(empty_batch(index))?;
                }
                Ok(())
            },
        );
        assert!(result.is_err());
    }

    #[test]
    #[cfg(panic = "unwind")]
    fn worker_panics_disconnect_a_full_queue_and_return_an_error() {
        let temp = tempfile::tempdir().unwrap();
        let code_db = CodeDB::new(temp.path().to_str().unwrap(), -1, 4096, 1024 * 1024);
        // Every registration fails: this manager deliberately has no slots.
        let manager = TasksManager::with_size(0);
        let result = run(
            &MockADS::new(),
            &code_db,
            &manager,
            1,
            1,
            1,
            1,
            false,
            |send| {
                for index in 0..9 {
                    send(empty_batch(index))?;
                }
                Ok(())
            },
        );
        assert!(result
            .unwrap_err()
            .to_string()
            .contains("persistence worker panicked"));
    }
}
