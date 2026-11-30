package orbital

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"sync"
	"sync/atomic"
	"time"
	"uuid"

	"github.com/openkcm/common-sdk/pkg/logger"
	"go.opentelemetry.io/otel/attribute"

	slogctx "github.com/veqryn/slog-context"

	"github.com/openkcm/orbital/internal/clock"
	"github.com/openkcm/orbital/internal/retry"
	"github.com/openkcm/orbital/internal/worker"
)

type (
	// Manager is the interface for managing jobs,
	// including their creation, state transitions, and lifecycle handling.
	Manager struct {
		wg         sync.WaitGroup
		started    atomic.Bool
		closed     chan struct{}
		cancelFunc context.CancelFunc
		runner     *worker.Runner
		closeOnce  sync.Once

		Config                    Config
		repo                      *Repository
		jobConfirmFunc            JobConfirmFunc
		taskResolveFunc           TaskResolveFunc
		jobDoneEventFunc          JobTerminatedEventFunc
		jobCanceledEventFunc      JobTerminatedEventFunc
		jobFailedEventFunc        JobTerminatedEventFunc
		jobGroupDoneEventFunc     JobGroupTerminatedEventFunc
		jobGroupCanceledEventFunc JobGroupTerminatedEventFunc
		jobGroupFailedEventFunc   JobGroupTerminatedEventFunc
		targets                   map[string]TargetManager
		metricsCollector          MetricCollector
	}

	// JobTerminatedEventFunc defines a callback function type for sending job events.
	JobTerminatedEventFunc func(ctx context.Context, job Job) error

	// ManagerOptsFunc is a function type to configure Manager options.
	ManagerOptsFunc func(mgr *Manager)

	// Config contains configuration for job processing.
	Config struct {
		// TaskLimitNum is the maximum number of tasks to process at once.
		TaskLimitNum int
		// ConfirmJobAfter is the delay before confirming a job.
		ConfirmJobAfter time.Duration
		// ConfirmJobWorkerConfig holds the configuration for the job confirmation worker.
		ConfirmJobWorkerConfig WorkerConfig
		// CreateTasksWorkerConfig holds the configuration for the task creation worker.
		CreateTasksWorkerConfig WorkerConfig
		// ReconcilesWorkerConfig holds the configuration for the reconciliation worker.
		ReconcileWorkerConfig WorkerConfig
		// NotifyWorkerConfig holds the configuration for the notification worker.
		NotifyWorkerConfig WorkerConfig
		// NotifyJobGroupWorkerConfig holds the configuration for the job group notification worker.
		NotifyJobGroupWorkerConfig WorkerConfig
		// ScheduleJobGroupWorkerConfig holds the configuration for the job group scheduling worker.
		ScheduleJobGroupWorkerConfig WorkerConfig
		// BackoffBaseIntervalSec is the base interval for exponential backoff in seconds.
		// Default is 10 seconds.
		BackoffBaseIntervalSec uint64
		// BackoffMaxIntervalSec is the maximum interval for exponential backoff in seconds.
		// Default is 10240 seconds (2 hours and 50 minutes).
		BackoffMaxIntervalSec uint64
		// MaxPendingReconciles is the maximum number of pending reconciles for a task before marking it as failed.
		// Default is 10.
		MaxPendingReconciles uint64
	}
)

// Default values for configs.
const (
	defConfirmJobAfter      = 0
	defNoOfWorker           = 5
	defWorkTimeout          = 5 * time.Second
	defTaskLimitNum         = 500
	defWorkExecInterval     = 10 * time.Second
	defReconcileInterval    = 5 * time.Second
	defBackoffBaseInterval  = 10
	defBackoffMaxInterval   = 10240
	defMaxPendingReconciles = 10
)

var (
	ErrManagerAlreadyStarted   = errors.New("manager was already started")
	ErrManagerNotStarted       = errors.New("manager was not started")
	ErrManagerInvalidConfig    = errors.New("manager has invalid configuration")
	ErrTaskResolverNotSet      = errors.New("taskResolver not set")
	ErrUnknownTaskResolverType = errors.New("unknown task resolver result type")
	ErrMsgFailedTasks          = "job has failed tasks"
	ErrJobUnCancelable         = errors.New("job cannot be canceled in its current state")
	ErrJobNotFound             = errors.New("job not found")
	ErrJobAlreadyExists        = errors.New("job already exists")
	ErrNoTargetManager         = errors.New("no target manager provided")
	ErrNoClientForTarget       = errors.New("no client for task target")
	ErrLoadingJob              = errors.New("failed to load job")
	ErrUpdatingJob             = errors.New("failed to update job")
	ErrTaskNotFound            = errors.New("task not found")
	ErrJobGroupEmpty           = errors.New("job group must not be empty")
	ErrJobGroupNotFound        = errors.New("job group not found")
	ErrJobGroupUnCancelable    = errors.New("job group cannot be canceled in its current state")
)

// NewManager creates a new Manager instance.
func NewManager(repo *Repository, taskResolver TaskResolveFunc, optFuncs ...ManagerOptsFunc) (*Manager, error) {
	if taskResolver == nil {
		return nil, ErrTaskResolverNotSet
	}
	mgr := &Manager{
		repo:            repo,
		taskResolveFunc: taskResolver,
		Config: Config{
			ConfirmJobWorkerConfig: WorkerConfig{
				NoOfWorkers:  defNoOfWorker,
				ExecInterval: defWorkExecInterval,
				Timeout:      defWorkTimeout,
			},
			CreateTasksWorkerConfig: WorkerConfig{
				NoOfWorkers:  defNoOfWorker,
				ExecInterval: defWorkExecInterval,
				Timeout:      defWorkTimeout,
			},
			ReconcileWorkerConfig: WorkerConfig{
				NoOfWorkers:  defNoOfWorker,
				ExecInterval: defReconcileInterval,
				Timeout:      defWorkTimeout,
			},
			NotifyWorkerConfig: WorkerConfig{
				NoOfWorkers:  defNoOfWorker,
				ExecInterval: defWorkExecInterval,
				Timeout:      defWorkTimeout,
			},
			ScheduleJobGroupWorkerConfig: WorkerConfig{
				NoOfWorkers:  defNoOfWorker,
				ExecInterval: defWorkExecInterval,
				Timeout:      defWorkTimeout,
			},
			NotifyJobGroupWorkerConfig: WorkerConfig{
				NoOfWorkers:  defNoOfWorker,
				ExecInterval: defWorkExecInterval,
				Timeout:      defWorkTimeout,
			},
			ConfirmJobAfter:        defConfirmJobAfter,
			TaskLimitNum:           defTaskLimitNum,
			BackoffBaseIntervalSec: defBackoffBaseInterval,
			BackoffMaxIntervalSec:  defBackoffMaxInterval,
			MaxPendingReconciles:   defMaxPendingReconciles,
		},
		jobConfirmFunc: func(_ context.Context, _ Job) (JobConfirmerResult, error) {
			return CompleteJobConfirmer(), nil
		},
		closed: make(chan struct{}),
	}
	for _, optFunc := range optFuncs {
		optFunc(mgr)
	}

	return mgr, nil
}

// WithJobConfirmFunc registers a function to confirm jobs.
func WithJobConfirmFunc(f JobConfirmFunc) ManagerOptsFunc {
	return func(opts *Manager) {
		opts.jobConfirmFunc = f
	}
}

// WithTargets set the map that maps the target string to its TargetManager.
func WithTargets(targets map[string]TargetManager) ManagerOptsFunc {
	return func(m *Manager) {
		m.targets = targets
	}
}

// WithManagerMetrics instruments every target Initiator with the given MetricsCollector.
func WithManagerMetrics(c MetricCollector) ManagerOptsFunc {
	return func(m *Manager) {
		m.metricsCollector = c
	}
}

// WithJobDoneEventFunc registers a function to send job done events.
func WithJobDoneEventFunc(f JobTerminatedEventFunc) ManagerOptsFunc {
	return func(m *Manager) {
		m.jobDoneEventFunc = f
	}
}

// WithJobCanceledEventFunc registers a function to send job canceled events.
func WithJobCanceledEventFunc(f JobTerminatedEventFunc) ManagerOptsFunc {
	return func(m *Manager) {
		m.jobCanceledEventFunc = f
	}
}

// WithJobFailedEventFunc registers a function to send job failed events.
func WithJobFailedEventFunc(f JobTerminatedEventFunc) ManagerOptsFunc {
	return func(m *Manager) {
		m.jobFailedEventFunc = f
	}
}

// WithJobGroupDoneEventFunc registers a function to send job group done events.
func WithJobGroupDoneEventFunc(f JobGroupTerminatedEventFunc) ManagerOptsFunc {
	return func(m *Manager) {
		m.jobGroupDoneEventFunc = f
	}
}

// WithJobGroupCanceledEventFunc registers a function to send job group canceled events.
func WithJobGroupCanceledEventFunc(f JobGroupTerminatedEventFunc) ManagerOptsFunc {
	return func(m *Manager) {
		m.jobGroupCanceledEventFunc = f
	}
}

// WithJobGroupFailedEventFunc registers a function to send job group failed events.
func WithJobGroupFailedEventFunc(f JobGroupTerminatedEventFunc) ManagerOptsFunc {
	return func(m *Manager) {
		m.jobGroupFailedEventFunc = f
	}
}

// Start starts the job manager to process jobs.
func (m *Manager) Start(ctx context.Context) error {
	if !m.isValidConfig(ctx) {
		return ErrManagerInvalidConfig
	}

	if m.started.Load() {
		return ErrManagerAlreadyStarted
	}

	runner := worker.Runner{
		Works: []worker.Work{
			{
				Name:         "confirm-job",
				Fn:           m.confirmJob,
				NoOfWorkers:  m.Config.ConfirmJobWorkerConfig.NoOfWorkers,
				ExecInterval: m.Config.ConfirmJobWorkerConfig.ExecInterval,
				Timeout:      m.Config.ConfirmJobWorkerConfig.Timeout,
			},
			{
				Name:         "create-task",
				Fn:           m.createTask,
				NoOfWorkers:  m.Config.CreateTasksWorkerConfig.NoOfWorkers,
				ExecInterval: m.Config.CreateTasksWorkerConfig.ExecInterval,
				Timeout:      m.Config.CreateTasksWorkerConfig.Timeout,
			},
			{
				Name:         "reconcile",
				Fn:           m.reconcile,
				ExecInterval: m.Config.ReconcileWorkerConfig.ExecInterval,
				NoOfWorkers:  m.Config.ReconcileWorkerConfig.NoOfWorkers,
				Timeout:      m.Config.ReconcileWorkerConfig.Timeout,
			},
			{
				Name:         "notify-event",
				Fn:           m.sendJobTerminatedEvent,
				ExecInterval: m.Config.NotifyWorkerConfig.ExecInterval,
				NoOfWorkers:  m.Config.NotifyWorkerConfig.NoOfWorkers,
				Timeout:      m.Config.NotifyWorkerConfig.Timeout,
			},
			{
				Name:         "schedule-job-group",
				Fn:           m.scheduleJobGroup,
				ExecInterval: m.Config.ScheduleJobGroupWorkerConfig.ExecInterval,
				NoOfWorkers:  m.Config.ScheduleJobGroupWorkerConfig.NoOfWorkers,
				Timeout:      m.Config.ScheduleJobGroupWorkerConfig.Timeout,
			},
			{
				Name:         "notify-job-group-event",
				Fn:           m.sendJobGroupTerminatedEvent,
				ExecInterval: m.Config.NotifyJobGroupWorkerConfig.ExecInterval,
				NoOfWorkers:  m.Config.NotifyJobGroupWorkerConfig.NoOfWorkers,
				Timeout:      m.Config.NotifyJobGroupWorkerConfig.Timeout,
			},
		},
	}
	m.runner = &runner
	ctx, cancel := context.WithCancel(ctx)

	m.cancelFunc = cancel
	m.started.Store(true)

	m.startResponseReaders(ctx)

	return runner.Run(ctx)
}

func (m *Manager) Stop(ctx context.Context) error {
	var closeErr error

	m.closeOnce.Do(func() {
		if !m.started.Load() {
			closeErr = ErrManagerNotStarted
			return
		}

		close(m.closed)

		if m.runner != nil {
			if err := m.runner.Stop(ctx); err != nil {
				closeErr = err
				return
			}
		}

		// Cancel runner context (stops response readers)
		if m.cancelFunc != nil {
			m.cancelFunc()
		}

		done := make(chan struct{})
		go func() {
			m.wg.Wait()
			close(done)
		}()

		select {
		case <-done:
		case <-ctx.Done():
			closeErr = ctx.Err()
		}

		closeErr = errors.Join(closeErr, m.closeClients(ctx))
	})

	return closeErr
}

// PrepareJob prepares a job by creating it in the repository with status CREATED.
// It validates the job labels before creating the job.
// It returns an error if a job with the same type and external ID in a non-terminal status already exists.
func (m *Manager) PrepareJob(ctx context.Context, job Job) (Job, error) {
	job.Labels = injectTraceIntoLabels(ctx, job.Labels)
	if err := job.Labels.Validate(); err != nil {
		return Job{}, err
	}

	job.Status = JobStatusCreated
	job, err := m.repo.createJob(ctx, job)
	if err != nil {
		if errors.Is(err, ErrEntityUniqueViolation) {
			return job, ErrJobAlreadyExists
		}
		return job, err
	}

	slogctx.Debug(ctx, "new job prepared", "jobId", job.ID, "externalId", job.ExternalID, "type", job.Type)
	return job, nil
}

// GetJob retrieves a job by its ID from the repository.
func (m *Manager) GetJob(ctx context.Context, jobID uuid.UUID) (Job, bool, error) {
	return m.repo.getJob(ctx, jobID)
}

// ListTasks retrieves tasks by query from the repository.
func (m *Manager) ListTasks(ctx context.Context, query ListTasksQuery) ([]Task, error) {
	return m.repo.listTasks(ctx, query)
}

// CancelJob cancels a job and associated running tasks. It updates the job status to "USER_CANCEL".
func (m *Manager) CancelJob(ctx context.Context, jobID uuid.UUID) error {
	return m.repo.transaction(ctx, func(ctx context.Context, repo Repository) error {
		slogctx.Debug(ctx, "canceling job", "jobId", jobID)
		job, ok, err := repo.getJobForUpdate(ctx, jobID)
		if err != nil {
			return fmt.Errorf("%w: %w", ErrLoadingJob, err)
		}
		if !ok {
			return ErrJobNotFound
		}
		if !job.isCancelable() {
			return ErrJobUnCancelable
		}

		job.Status = JobStatusUserCanceled
		job.ErrorMessage = "job has been canceled by the user"

		if err := m.updateJobAndCreateJobEvent(ctx, repo, job); err != nil {
			return fmt.Errorf("%w: %w", ErrUpdatingJob, err)
		}

		return nil
	})
}

// PrepareJobGroup creates a job group and all its jobs in a single transaction.
// All jobs are created with SCHEDULED status and the job group is created with CREATED status.
// Returns an error if no jobs are provided or if any labels validation fails.
func (m *Manager) PrepareJobGroup(ctx context.Context, group JobGroup) (JobGroup, error) {
	if len(group.Jobs) == 0 {
		return JobGroup{}, ErrJobGroupEmpty
	}

	if err := group.Labels.Validate(); err != nil {
		return JobGroup{}, err
	}

	for i := range group.Jobs {
		group.Jobs[i].Labels = injectTraceIntoLabels(ctx, group.Jobs[i].Labels)
		if err := group.Jobs[i].Labels.Validate(); err != nil {
			return JobGroup{}, err
		}
	}

	group.Status = JobGroupStatusCreated
	jobs := group.Jobs

	var err error
	err = m.repo.transaction(ctx, func(ctx context.Context, repo Repository) error {
		group, err = repo.createJobGroup(ctx, group)
		if err != nil {
			return err
		}

		createdJobs := make([]Job, 0, len(jobs))
		for i, job := range jobs {
			job.Labels = mergeLabels(job.Labels, Labels{
				LabelKeyJobGroupID:       group.ID.String(),
				LabelKeyJobGroupOrderKey: strconv.Itoa(i),
			})
			job.Status = JobStatusScheduled

			createdJob, err := repo.createJob(ctx, job)
			if err != nil {
				return err
			}
			createdJobs = append(createdJobs, createdJob)
		}
		group.Jobs = createdJobs

		return nil
	})
	if err != nil {
		return JobGroup{}, err
	}

	slogctx.Debug(ctx, "new job group prepared", "jobGroupId", group.ID, "type", group.Type, "jobCount", len(group.Jobs))
	return group, nil
}

// GetJobGroup retrieves a job group by its ID along with all its jobs.
// Returns (job group, true, nil) if found, or (empty, false, nil) if not found.
// Returns an error if a repository or sorting operation fails.
func (m *Manager) GetJobGroup(ctx context.Context, groupID uuid.UUID) (JobGroup, bool, error) {
	group, found, err := m.repo.getJobGroup(ctx, groupID)
	if err != nil {
		return JobGroup{}, false, err
	}
	if !found {
		return JobGroup{}, false, nil
	}

	jobs, err := m.repo.listOrderedGroupJobs(ctx, groupID)
	if err != nil {
		return JobGroup{}, false, err
	}

	group.Jobs = jobs

	return group, true, nil
}

// CancelJobGroup cancels a job group. Scheduled jobs will no longer be promoted.
// Returns ErrJobGroupNotFound or ErrJobGroupUnCancelable if already terminal.
func (m *Manager) CancelJobGroup(ctx context.Context, groupID uuid.UUID) error {
	return m.repo.transaction(ctx, func(ctx context.Context, repo Repository) error {
		ctx = slogctx.With(ctx, "jobGroupId", groupID)
		slogctx.Debug(ctx, "canceling job group")

		group, found, err := repo.getJobGroupForUpdate(ctx, groupID)
		if err != nil {
			return err
		}
		if !found {
			return ErrJobGroupNotFound
		}
		if !group.isCancelable() {
			return ErrJobGroupUnCancelable
		}

		group.Status = JobGroupStatusCanceled
		group.ErrorMessage = "job group has been canceled by the user"
		ctx = slogctx.With(ctx, "status", group.Status)

		if err := repo.updateJobGroup(ctx, group); err != nil {
			return err
		}

		return m.recordJobGroupTerminatedEvent(ctx, repo, group)
	})
}

// scheduleJobGroup manages sequential job execution within job groups.
func (m *Manager) scheduleJobGroup(ctx context.Context) error {
	return m.repo.transaction(ctx, func(ctx context.Context, repo Repository) error {
		groups, err := repo.listJobGroups(ctx, ListJobGroupsQuery{
			StatusIn:           []JobGroupStatus{JobGroupStatusCreated, JobGroupStatusProcessing},
			Limit:              1,
			RetrievalModeQueue: true,
			OrderByUpdatedAt:   true,
		})
		if err != nil {
			return err
		}
		if len(groups) == 0 {
			return nil
		}

		group := groups[0]
		ctx = slogctx.With(ctx, "jobGroupId", group.ID)

		jobs, err := repo.listOrderedGroupJobs(ctx, group.ID)
		if err != nil {
			return err
		}

		if err := evaluateJobs(jobs).apply(ctx, repo, &group); err != nil {
			return err
		}
		if group.hasTerminalState() {
			ctx = slogctx.With(ctx, "status", group.Status)
			return m.recordJobGroupTerminatedEvent(ctx, repo, group)
		}
		return nil
	})
}

// confirmJob processes jobs in the CREATED state that were created before a specified delay
// and attempts to confirm them within a transaction.
func (m *Manager) confirmJob(ctx context.Context) error {
	return m.repo.transaction(ctx, func(ctx context.Context, repo Repository) error {
		now := clock.Now()
		jobs, err := repo.listJobs(ctx, ListJobsQuery{
			StatusIn:           []JobStatus{JobStatusCreated, JobStatusConfirming},
			CreatedAt:          clock.ToUnixNano(now.Add(-m.Config.ConfirmJobAfter)),
			Limit:              1,
			RetrievalModeQueue: true,
			OrderByUpdatedAt:   true,
		})
		if err != nil {
			slogctx.Error(ctx, "listing jobs to be confirmed failed", "error", err)
			return err
		}
		if len(jobs) == 0 {
			slogctx.Log(ctx, logger.LevelTrace, "no jobs to confirm")
			return nil
		}
		job := jobs[0]

		ctx = slogctx.With(ctx, "jobId", job.ID, "externalId", job.ExternalID, "type", job.Type)
		slogctx.Debug(ctx, "confirming job")

		err = m.handleConfirmJob(ctx, repo, job)
		if err != nil {
			slogctx.Error(ctx, "failed to confirm job", "error", err)
		}
		slogctx.Debug(ctx, "job confirmed", "status", job.Status)

		return err
	})
}

// handleConfirmJob executes the confirmation function for a job and updates its state
// based on the confirmation result returned by the function.
func (m *Manager) handleConfirmJob(ctx context.Context, repo Repository, job Job) error {
	res, err := m.jobConfirmFunc(ctx, job)
	if err != nil {
		slogctx.Error(ctx, "error in job confirmation function", "error", err)
		// NOTE: here we update the job to change the updated_at timestamp in order to spread the fetching of jobs.
		return repo.updateJob(ctx, job)
	}
	slogctx.Debug(ctx, "job confirmation function executed successfully", "result type", res.Type())
	switch r := res.(type) {
	case jobConfirmerProcessing:
		job.Status = JobStatusConfirming
	case jobConfirmerCanceled:
		job.Status = JobStatusConfirmCanceled
		job.ErrorMessage = r.reason
		return m.updateJobAndCreateJobEvent(ctx, repo, job)
	case jobConfirmerDone:
		job.Status = JobStatusConfirmed
	default:
		msg := "unknown job confirmer result type"
		slogctx.Error(ctx, msg, "result type", res.Type())
		job.Status = JobStatusConfirmCanceled
		job.ErrorMessage = msg
		return m.updateJobAndCreateJobEvent(ctx, repo, job)
	}
	return repo.updateJob(ctx, job)
}

// createTask orchestrates the creation of tasks for jobs in the repository.
// It retrieves jobs, resolves their targets, creates tasks, updates job states,
// and manages job cursors within a transactional context.
func (m *Manager) createTask(ctx context.Context) error {
	return m.repo.transaction(ctx, func(ctx context.Context, repo Repository) error {
		job, ok, err := m.jobForTaskCreation(ctx, repo)
		if err != nil {
			slogctx.Error(ctx, "failed to get job for task creation", "error", err)
			return err
		}
		if !ok {
			slogctx.Log(ctx, logger.LevelTrace, "no jobs found for task creation")
			return nil
		}

		return m.createTasksForJob(ctx, repo, job)
	})
}

//nolint:cyclop,funlen
func (m *Manager) createTasksForJob(ctx context.Context, repo Repository, job Job) error {
	ctx = slogctx.With(ctx, "jobId", job.ID, "externalId", job.ExternalID, "type", job.Type)
	slogctx.Debug(ctx, "creating tasks for job")

	// Start a linked span for the entire resolution step, linking back to the
	// trace that was active when the job was originally prepared.
	ctx, span := startLinkedSpan(ctx, job.Type, job.Labels[LabelTraceparent], job.Labels[LabelTracestate])
	defer span.End()

	jobCursor, found, err := m.getJobCursor(ctx, repo, job.ID)
	if err != nil {
		slogctx.Error(ctx, "failed to get job cursor", "error", err)
		return err
	}

	resolverResult, err := m.taskResolveFunc(ctx, job, jobCursor.Cursor)
	if err != nil {
		slogctx.Error(ctx, "error in task resolver function", "error", err)
		// NOTE: here we update the job to change the updated_at timestamp in order to spread the fetching of jobs.
		return repo.updateJob(ctx, job)
	}
	slogctx.Debug(ctx, "task resolver function executed successfully", "type", resolverResult.Type())

	switch r := resolverResult.(type) {
	case taskResolverProcessing:
		err = m.handleTaskInfo(ctx, repo, job.ID, r.taskInfo)
		if err != nil {
			if errors.Is(err, ErrNoClientForTarget) {
				job.Status = JobStatusFailed
				job.ErrorMessage = err.Error()
				return m.updateJobAndCreateJobEvent(ctx, repo, job)
			}
			return err
		}
		job.Status = JobStatusResolving

		if r.cursor == "" {
			break
		}
		jobCursor.Cursor = r.cursor
		err = m.createOrUpdateCursor(ctx, repo, found, jobCursor)
		if err != nil {
			slogctx.Error(ctx, "failed to create/update tasks cursor for job", "error", err)
			return err
		}
	case taskResolverCanceled:
		job.Status = JobStatusResolveCanceled
		job.ErrorMessage = r.reason
		return m.updateJobAndCreateJobEvent(ctx, repo, job)
	case taskResolverDone:
		err = m.handleTaskInfo(ctx, repo, job.ID, r.taskInfo)
		if err != nil {
			if errors.Is(err, ErrNoClientForTarget) {
				job.Status = JobStatusFailed
				job.ErrorMessage = err.Error()
				return m.updateJobAndCreateJobEvent(ctx, repo, job)
			}
			return err
		}
		job.Status = JobStatusReady
	default:
		msg := "unknown task resolver result type"
		job.Status = JobStatusResolveCanceled
		job.ErrorMessage = msg
		slogctx.Error(ctx, msg, "type", resolverResult.Type())
		return m.updateJobAndCreateJobEvent(ctx, repo, job)
	}

	return repo.updateJob(ctx, job)
}

func (m *Manager) handleTaskInfo(ctx context.Context, repo Repository, jobID uuid.UUID, info []TaskInfo) error {
	if len(info) == 0 {
		slogctx.Debug(ctx, "no task info returned from task resolver")
		return nil
	}

	err := m.targetsExist(info)
	if err != nil {
		slogctx.Error(ctx, "failed to resolve task targets for job", "error", err)
		return err
	}

	_, err = repo.createTasks(ctx, newTasks(jobID, info))
	if err != nil {
		slogctx.Error(ctx, "failed to create tasks for job", "error", err)
		return err
	}

	return nil
}

// targetsExist checks if all targets in the provided TaskInfo slice have corresponding clients.
// It returns an error if any target does not have a corresponding client.
func (m *Manager) targetsExist(infos []TaskInfo) error {
	for _, info := range infos {
		if _, ok := m.targets[info.Target]; !ok {
			return fmt.Errorf("%w target: %s", ErrNoClientForTarget, info.Target)
		}
	}
	return nil
}

// createOrUpdateCursor creates or updates a JobCursor in the repository.
// If the JobCursor is found, it updates the existing record; otherwise, it creates a new one.
func (m *Manager) createOrUpdateCursor(ctx context.Context, repo Repository, found bool, jobCursor JobCursor) error {
	if found {
		return repo.updateJobCursor(ctx, jobCursor)
	}
	_, err := repo.createJobCursor(ctx, jobCursor)
	return err
}

// jobForTaskCreation retrieves the next job eligible for task creation from the repository.
// It searches for jobs with statuses "resolving" or "confirmed" that were created at the
// current UTC Unix timestamp. Returns the job, a boolean indicating if a job was found,
// and an error if the retrieval fails.
func (m *Manager) jobForTaskCreation(ctx context.Context, repo Repository) (Job, bool, error) {
	var empty Job
	jobs, err := repo.listJobs(ctx, ListJobsQuery{
		StatusIn:           []JobStatus{JobStatusResolving, JobStatusConfirmed},
		CreatedAt:          clock.NowUnixNano(),
		Limit:              1,
		RetrievalModeQueue: true,
		OrderByUpdatedAt:   true,
	})
	if err != nil {
		return empty, false, err
	}
	if len(jobs) == 0 {
		return empty, false, nil
	}
	return jobs[0], true, nil
}

// getJobCursor retrieves the JobCursor for a given job ID from the repository.
// If the JobCursor is not found, it initializes a new JobCursor with the provided job ID.
func (m *Manager) getJobCursor(ctx context.Context, repo Repository, jobID uuid.UUID) (JobCursor, bool, error) {
	jobCursor, found, err := repo.getJobCursor(ctx, jobID)
	if err != nil {
		return JobCursor{}, false, err
	}
	if !found {
		jobCursor.ID = jobID
	}
	return jobCursor, found, nil
}

// reconcile processes a job that is in state READY or PROCESSING.
// It sends a task request for each task of the job that is in state CREATED or PROCESSING.
// It terminates the job if all tasks are processed.
// It updates the job status to DONE if all tasks are processed successfully or to FAILED if any task failed.
func (m *Manager) reconcile(ctx context.Context) error {
	return m.repo.transaction(ctx, func(ctx context.Context, repo Repository) error {
		job, err := m.getJobForReconcile(ctx, repo)
		if err != nil {
			slogctx.Error(ctx, "failed to get job to be reconciled", "error", err)
			return err
		}
		if job.ID == uuid.Nil() {
			slogctx.Log(ctx, logger.LevelTrace, "no jobs ready for reconciliation")
			return nil
		}

		ctx = slogctx.With(ctx, "jobId", job.ID, "externalId", job.ExternalID, "type", job.Type)

		job.Status = JobStatusProcessing

		// Check if there are any tasks not terminated yet,
		// ignoring the reconcile ready flag.
		tasks, err := repo.listTasks(ctx, ListTasksQuery{
			JobID:    job.ID,
			StatusIn: []TaskStatus{TaskStatusCreated, TaskStatusProcessing},
			Limit:    1,
		})
		if err != nil {
			slogctx.Error(ctx, "listing not terminated tasks for job failed", "error", err)
			return err
		}

		if len(tasks) == 0 {
			slogctx.Debug(ctx, "all tasks for job are processed, terminating job")
			return m.terminateJob(ctx, repo, job)
		}

		tasks, err = repo.listTasks(ctx, ListTasksQuery{
			JobID:              job.ID,
			IsReconcileReady:   true,
			StatusIn:           []TaskStatus{TaskStatusCreated, TaskStatusProcessing},
			OrderByUpdatedAt:   true,
			RetrievalModeQueue: true,
			Limit:              m.Config.TaskLimitNum,
		})
		if err != nil {
			slogctx.Error(ctx, "listing tasks to be reconciled failed", "error", err)
			return err
		}

		m.handleTasks(ctx, repo, job, tasks)

		return repo.updateJob(ctx, job)
	})
}

// getJobForReconcile retrieves the next job that is ready for reconciliation.
func (m *Manager) getJobForReconcile(ctx context.Context, repo Repository) (Job, error) {
	jobs, err := repo.listJobs(ctx, ListJobsQuery{
		StatusIn:           []JobStatus{JobStatusReady, JobStatusProcessing},
		CreatedAt:          clock.NowUnixNano(),
		OrderByUpdatedAt:   true,
		RetrievalModeQueue: true,
		Limit:              1,
	})
	if err != nil {
		return Job{}, err
	}

	if len(jobs) == 0 {
		return Job{}, nil
	}

	return jobs[0], nil
}

// terminateJob updates the job status to DONE or FAILED based on the status of its tasks.
func (m *Manager) terminateJob(ctx context.Context, repo Repository, job Job) error {
	slogctx.Debug(ctx, "terminating job")
	job.Status = JobStatusDone

	tasks, err := repo.listTasks(ctx, ListTasksQuery{
		JobID:    job.ID,
		StatusIn: []TaskStatus{TaskStatusFailed},
		Limit:    1,
	})
	if err != nil {
		slogctx.Error(ctx, "listing failed tasks for job failed", "error", err)
		return err
	}
	if len(tasks) > 0 {
		slogctx.Debug(ctx, "job has failed tasks, marking job as failed", "count", len(tasks))
		job.ErrorMessage = ErrMsgFailedTasks
		job.Status = JobStatusFailed
	}

	return m.updateJobAndCreateJobEvent(ctx, repo, job)
}

// handleTasks handles a list of tasks concurrently.
func (m *Manager) handleTasks(ctx context.Context, repo Repository, job Job, tasks []Task) {
	if len(tasks) == 0 {
		return
	}

	var wg sync.WaitGroup
	for _, task := range tasks {
		wg.Add(1)
		go m.handleTask(ctx, &wg, repo, job, task)
	}
	wg.Wait()
}

// handleTask handles a single task.
// It checks if the task can be sent based on its sent count and max sent count.
// If the task has reached its max sent count, it updates the task status to FAILED.
// If the task can be sent, it retrieves the corresponding client,
// sends the task request, and updates the task.
func (m *Manager) handleTask(ctx context.Context, wg *sync.WaitGroup, repo Repository, job Job, task Task) {
	defer wg.Done()

	ctx = slogctx.With(ctx, "externalId", job.ExternalID, "taskId", task.ID, "etag", task.ETag, "target",
		task.Target, "status", task.Status, "reconcileCount", task.ReconcileCount,
		"reconcileAfterSec", task.ReconcileAfterSec)

	if task.ReconcileCount >= m.Config.MaxPendingReconciles {
		slogctx.Debug(ctx, "max reconcile count for task exceeded")
		task.ETag = uuid.New().String()
		task.Status = TaskStatusFailed
		repo.updateTask(ctx, task) //nolint:errcheck
		if m.metricsCollector != nil {
			m.metricsCollector.RecordError(ctx, "MaxReconcileExceeded",
				attribute.String("task.type", task.Type),
				attribute.String("task.target", task.Target),
			)
		}
		return
	}

	mgrTarget, err := m.getTargetManager(task.Target)
	if err != nil {
		slogctx.Error(ctx, "getting manager target", "error", err)
		task.ETag = uuid.New().String()
		task.Status = TaskStatusFailed
		task.ErrorMessage = err.Error()
		repo.updateTask(ctx, task) //nolint:errcheck
		if m.metricsCollector != nil {
			m.metricsCollector.RecordError(ctx, "TargetNotFound",
				attribute.String("task.type", task.Type),
				attribute.String("task.target", task.Target),
			)
		}
		return
	}

	task.LastReconciledAt = clock.NowUnixNano()
	task.ReconcileCount++
	task.Status = TaskStatusProcessing
	task.ReconcileAfterSec = retry.ExponentialBackoffInterval(
		m.Config.BackoffBaseIntervalSec,
		m.Config.BackoffMaxIntervalSec,
		task.ReconcileCount,
	)

	req := TaskRequest{
		TaskID:               task.ID,
		Type:                 task.Type,
		ExternalID:           job.ExternalID,
		Data:                 task.Data,
		WorkingState:         task.WorkingState,
		ETag:                 task.ETag,
		TaskCreatedAt:        task.CreatedAt,
		TaskLastReconciledAt: task.LastReconciledAt,
	}

	if mgrTarget.Signer != nil {
		signature, err := mgrTarget.Signer.Sign(ctx, req)
		if err != nil {
			slogctx.Warn(ctx, "task request signing failed , marking task as failed")
			task.Status = TaskStatusFailed
			repo.updateTask(ctx, task) //nolint:errcheck
			return
		}
		req.addMeta(signature)
	}

	slogctx.Debug(ctx, "sending task request", slog.Any("request", req))

	// Always propagate the job's originating trace context via MetaData so the
	// operator can create a linked span on the processing side.
	if tp := job.Labels[LabelTraceparent]; tp != "" {
		meta := map[string]string{LabelTraceparent: tp}
		if ts := job.Labels[LabelTracestate]; ts != "" {
			meta[LabelTracestate] = ts
		}
		req.addMeta(meta)
	}

	start := time.Now()
	err = mgrTarget.Client.SendTaskRequest(ctx, req)
	if m.metricsCollector != nil {
		m.metricsCollector.RecordOperation(ctx, "SendTaskRequest", time.Since(start), err != nil,
			attribute.String("task.type", task.Type),
			attribute.String("task.target", task.Target),
		)
	}
	if err != nil {
		slogctx.Error(ctx, "failed to send task request", "error", err)
		repo.updateTask(ctx, task) //nolint:errcheck
		return
	}
	task.TotalSentCount++

	repo.updateTask(ctx, task) //nolint:errcheck
}

func (m *Manager) getTargetManager(target string) (TargetManager, error) {
	mgrTarget, ok := m.targets[target]
	if !ok {
		return TargetManager{}, fmt.Errorf("%w: %s", ErrNoTargetManager, target)
	}
	if mgrTarget.Client == nil {
		return TargetManager{}, fmt.Errorf("%w: %s", ErrNoClientForTarget, target)
	}
	return mgrTarget, nil
}

// updateJobAndCreateJobEvent updates the given job in the repository and records a job event.
// It logs errors if updating the job or creating the job event fails.
// Returns an error if any operation fails.
func (m *Manager) updateJobAndCreateJobEvent(ctx context.Context, repo Repository, job Job) error {
	err := m.recordJobTerminatedEvent(ctx, repo, job)
	if err != nil {
		slogctx.Error(ctx, "failed to record job terminated event", "error", err)
		return err
	}
	return repo.updateJob(ctx, job)
}

// startResponseReaders starts goroutines to handle responses from each target Initiator.
func (m *Manager) startResponseReaders(ctx context.Context) {
	for target, mgrTarget := range m.targets {
		m.wg.Add(1)
		go func(ctx context.Context, target string, mgrTarget TargetManager) {
			defer m.wg.Done()
			m.handleResponses(ctx, mgrTarget, target)
		}(ctx, target, mgrTarget)
	}
}

// handleResponses continuously reads TaskResponse messages from a client.
func (m *Manager) handleResponses(ctx context.Context, mgrTarget TargetManager, target string) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-m.closed:
			return
		default:
			cli := mgrTarget.Client
			if cli == nil {
				slogctx.Warn(ctx, "initiator client is nil", "target", target)
				return
			}
			resp, err := cli.ReceiveTaskResponse(ctx)
			if err != nil {
				if m.metricsCollector != nil {
					m.metricsCollector.RecordError(ctx, "ReceiveTaskResponse",
						attribute.String("task.target", target),
					)
				}
				slogctx.Error(ctx, "error receiving task response from target", "error", err, "target", target)
				continue
			}

			newCtx := slogctx.With(ctx, "target", target, "externalId", resp.ExternalID, "taskId", resp.TaskID.String(), "etag", resp.ETag)
			slogctx.Debug(newCtx, "received task response")

			isValid := isValidSignature(newCtx, mgrTarget, resp)
			if !isValid {
				slogctx.Warn(newCtx, "task response signature verification failed, discarding response")
				continue
			}

			if err := m.processResponse(newCtx, resp); err != nil {
				slogctx.Error(newCtx, "failed to process task response", "error", err)
			}
		}
	}
}

// processResponse applies a TaskResponse to the corresponding Task in the repository.
func (m *Manager) processResponse(ctx context.Context, resp TaskResponse) error {
	return m.repo.transaction(ctx, func(txCtx context.Context, repo Repository) error {
		task, found, err := repo.getTaskForUpdate(txCtx, resp.TaskID)
		if err != nil {
			return err
		}

		if !found {
			return fmt.Errorf("%w, taskID: %s", ErrTaskNotFound, resp.TaskID)
		}

		txCtx = slogctx.With(txCtx, "externalId", resp.ExternalID, "taskId", task.ID, "etag", task.ETag)

		if resp.ETag != task.ETag {
			slogctx.Debug(txCtx, "discarding stale response")
			return nil
		}

		task.WorkingState = resp.WorkingState
		task.ETag = uuid.New().String() // Generate a new ETag for the updated task
		task.Status = TaskStatus(resp.Status)
		task.ReconcileAfterSec = resp.ReconcileAfterSec
		task.LastReconciledAt = clock.NowUnixNano() // Update the last reconciled time to now unix to reset it.
		task.ReconcileCount = 0                     // Reset the reconcile count since the task has been processed successfully.
		task.TotalReceivedCount++
		if task.Status == TaskStatusFailed {
			slogctx.Debug(txCtx, "task failed", "errorMessage", resp.ErrorMessage)
			task.ErrorMessage = resp.ErrorMessage
		}

		return repo.updateTask(txCtx, task)
	})
}

func (m *Manager) closeClients(ctx context.Context) error {
	var errs []error
	for target, mgrTarget := range m.targets {
		if mgrTarget.Client == nil {
			continue
		}
		if err := mgrTarget.Client.Close(ctx); err != nil {
			errs = append(errs, fmt.Errorf("target %s: %w", target, err))
		}
	}

	return errors.Join(errs...)
}

func (m *Manager) isValidConfig(ctx context.Context) bool {
	for target, mgrTarget := range m.targets {
		if mgrTarget.MustCheckSignature && mgrTarget.Verifier == nil {
			slogctx.Error(ctx, "signature verification is enabled but no signature verifier is set for", "target", target)
			return false
		}
	}
	return true
}

func isValidSignature(ctx context.Context, mgrTarget TargetManager, resp TaskResponse) bool {
	if !mgrTarget.MustCheckSignature {
		return true
	}
	if mgrTarget.Verifier == nil {
		slogctx.Error(ctx, "signature verification is enabled but no signature verifier is set")
		return false
	}
	err := mgrTarget.Verifier.Verify(ctx, resp)
	if err != nil {
		slogctx.Error(ctx, "failed while verifying task response signature", "error", err)
		return false
	}
	return true
}
