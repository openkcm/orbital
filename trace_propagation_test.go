package orbital_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"

	"github.com/openkcm/orbital"
	"github.com/openkcm/orbital/respondertest"
)

// captureInitiator is a fake Initiator that records the last TaskRequest sent to it.
type captureInitiator struct {
	sent chan orbital.TaskRequest
}

func (c *captureInitiator) SendTaskRequest(_ context.Context, req orbital.TaskRequest) error {
	c.sent <- req
	return nil
}

func (c *captureInitiator) ReceiveTaskResponse(_ context.Context) (orbital.TaskResponse, error) {
	return orbital.TaskResponse{}, nil
}

func (c *captureInitiator) Close(_ context.Context) error {
	return nil
}

// buildTraceparent creates and immediately ends a span, returning its W3C traceparent header value.
func buildTraceparent(t *testing.T) (string, trace.SpanContext) {
	t.Helper()
	ctx, span := otel.Tracer("test").Start(t.Context(), "originating-request")
	carrier := propagation.MapCarrier{}
	otel.GetTextMapPropagator().Inject(ctx, carrier)
	span.End()
	tp := carrier.Get("traceparent")
	require.NotEmpty(t, tp, "traceparent must be non-empty with an active OTel provider")
	return tp, span.SpanContext()
}

// --- injectTraceIntoLabels ---

func TestInjectTraceIntoLabels(t *testing.T) {
	t.Run("no active span leaves nil labels unchanged", func(t *testing.T) {
		installOTel(t)
		got := orbital.InjectTraceIntoLabels(context.Background(), nil)
		assert.Nil(t, got)
	})

	t.Run("no active span leaves non-nil labels unchanged", func(t *testing.T) {
		installOTel(t)
		in := orbital.Labels{"key": "value"}
		got := orbital.InjectTraceIntoLabels(context.Background(), in)
		assert.Equal(t, in, got)
		assert.Empty(t, got[orbital.LabelTraceparent])
	})

	t.Run("active span injects traceparent into nil labels", func(t *testing.T) {
		installOTel(t)
		ctx, span := otel.Tracer("test").Start(context.Background(), "op")
		defer span.End()
		got := orbital.InjectTraceIntoLabels(ctx, nil)
		assert.NotEmpty(t, got[orbital.LabelTraceparent])
	})

	t.Run("active span injects traceparent and preserves existing labels", func(t *testing.T) {
		installOTel(t)
		ctx, span := otel.Tracer("test").Start(context.Background(), "op")
		defer span.End()
		got := orbital.InjectTraceIntoLabels(ctx, orbital.Labels{"tenant": "acme"})
		assert.Equal(t, "acme", got["tenant"])
		assert.NotEmpty(t, got[orbital.LabelTraceparent])
	})

	t.Run("existing traceparent is not overwritten", func(t *testing.T) {
		installOTel(t)
		ctx, span := otel.Tracer("test").Start(context.Background(), "op")
		defer span.End()
		const callerTP = "00-deadbeefdeadbeefdeadbeefdeadbeef-deadbeefdeadbeef-01"
		got := orbital.InjectTraceIntoLabels(ctx, orbital.Labels{orbital.LabelTraceparent: callerTP})
		assert.Equal(t, callerTP, got[orbital.LabelTraceparent])
	})
}

// --- PrepareJob ---

func TestPrepareJob_TraceContext(t *testing.T) {
	t.Run("active span is captured into job labels", func(t *testing.T) {
		installOTel(t)
		db, store := createSQLStore(t)
		defer clearTables(t, db)
		repo := orbital.NewRepository(store)
		mgr, err := orbital.NewManager(repo, mockTaskResolveFunc())
		require.NoError(t, err)

		ctx, span := otel.Tracer("test").Start(t.Context(), "http-request")
		defer span.End()

		job, err := mgr.PrepareJob(ctx, orbital.Job{Type: "type", ExternalID: "span-active"})
		require.NoError(t, err)
		assert.NotEmpty(t, job.Labels[orbital.LabelTraceparent])
	})

	t.Run("no active span produces no traceparent label", func(t *testing.T) {
		installOTel(t)
		db, store := createSQLStore(t)
		defer clearTables(t, db)
		repo := orbital.NewRepository(store)
		mgr, err := orbital.NewManager(repo, mockTaskResolveFunc())
		require.NoError(t, err)

		job, err := mgr.PrepareJob(t.Context(), orbital.Job{Type: "type", ExternalID: "no-span"})
		require.NoError(t, err)
		assert.Empty(t, job.Labels[orbital.LabelTraceparent])
	})

	t.Run("caller-set traceparent is not overwritten", func(t *testing.T) {
		installOTel(t)
		db, store := createSQLStore(t)
		defer clearTables(t, db)
		repo := orbital.NewRepository(store)
		mgr, err := orbital.NewManager(repo, mockTaskResolveFunc())
		require.NoError(t, err)

		ctx, span := otel.Tracer("test").Start(t.Context(), "http-request")
		defer span.End()

		const callerTP = "00-deadbeefdeadbeefdeadbeefdeadbeef-deadbeefdeadbeef-01"
		job, err := mgr.PrepareJob(ctx, orbital.Job{
			Type:       "type",
			ExternalID: "caller-tp",
			Labels:     orbital.Labels{orbital.LabelTraceparent: callerTP},
		})
		require.NoError(t, err)
		assert.Equal(t, callerTP, job.Labels[orbital.LabelTraceparent])
	})
}

// --- PrepareJobGroup ---

func TestPrepareJobGroup_InjectsTraceIntoAllJobs(t *testing.T) {
	installOTel(t)
	db, store := createSQLStore(t)
	defer clearTables(t, db)
	repo := orbital.NewRepository(store)
	mgr, err := orbital.NewManager(repo, mockTaskResolveFunc())
	require.NoError(t, err)

	ctx, span := otel.Tracer("test").Start(t.Context(), "http-request")
	defer span.End()

	group, err := mgr.PrepareJobGroup(ctx, orbital.JobGroup{
		Type: "group-type",
		Jobs: []orbital.Job{
			{Type: "job-1", ExternalID: "ext-1"},
			{Type: "job-2", ExternalID: "ext-2"},
		},
	})
	require.NoError(t, err)
	for i, j := range group.Jobs {
		assert.NotEmpty(t, j.Labels[orbital.LabelTraceparent],
			"job[%d] (%s) should carry a traceparent", i, j.Type)
	}
}

// --- createTasksForJob: linked span reaches taskResolveFunc ---

func TestCreateTasksForJob_StartsLinkedSpan(t *testing.T) {
	sr := installOTel(t)
	db, store := createSQLStore(t)
	defer clearTables(t, db)
	repo := orbital.NewRepository(store)

	tp, parentSC := buildTraceparent(t)

	// Create a job in CONFIRMED state with trace labels (bypassing PrepareJob).
	job, err := orbital.CreateRepoJob(repo)(t.Context(), orbital.Job{
		Type:       "resolve-type",
		ExternalID: "ext-id",
		Status:     orbital.JobStatusConfirmed,
		Labels:     orbital.Labels{orbital.LabelTraceparent: tp},
	})
	require.NoError(t, err)

	// Capture the SpanContext seen inside the resolver.
	var resolverSC trace.SpanContext
	resolver := func(ctx context.Context, _ orbital.Job, _ orbital.TaskResolverCursor) (orbital.TaskResolverResult, error) {
		resolverSC = trace.SpanFromContext(ctx).SpanContext()
		return orbital.CompleteTaskResolver(), nil
	}
	mgr, err := orbital.NewManager(repo, resolver)
	require.NoError(t, err)

	err = orbital.CreateTasksForJob(mgr)(t.Context(), *repo, job)
	require.NoError(t, err)

	// The resolver should have seen a valid, active span.
	assert.True(t, resolverSC.IsValid(), "resolver ctx must carry a valid span")

	// The span started by createTasksForJob ends when the function returns, so it
	// must appear in the recorder. It must have a link to the original trace.
	var linkedSpan bool
	for _, s := range sr.Ended() {
		for _, link := range s.Links() {
			if link.SpanContext.TraceID() == parentSC.TraceID() {
				linkedSpan = true
				break
			}
		}
		if linkedSpan {
			break
		}
	}
	assert.True(t, linkedSpan,
		"expected a recorded span with a link to the originating trace ID %s", parentSC.TraceID())
}

// --- handleTask: trace context forwarded in TaskRequest.MetaData ---

func TestReconcile_PropagatesTraceIntoMetaData(t *testing.T) {
	installOTel(t)
	db, store := createSQLStore(t)
	defer clearTables(t, db)
	repo := orbital.NewRepository(store)

	tp, _ := buildTraceparent(t)

	const expTarget = "target-1"
	captured := make(chan orbital.TaskRequest, 1)

	job, err := orbital.CreateRepoJob(repo)(t.Context(), orbital.Job{
		Status: orbital.JobStatusProcessing,
		Labels: orbital.Labels{orbital.LabelTraceparent: tp},
	})
	require.NoError(t, err)

	_, err = orbital.CreateRepoTasks(repo)(t.Context(), []orbital.Task{{
		JobID:  job.ID,
		Type:   "task-type",
		Target: expTarget,
		Status: orbital.TaskStatusCreated,
		ETag:   "etag",
	}})
	require.NoError(t, err)

	mgr, err := orbital.NewManager(repo, mockTaskResolveFunc(),
		orbital.WithTargets(map[string]orbital.TargetManager{
			expTarget: {Client: &captureInitiator{sent: captured}},
		}),
	)
	require.NoError(t, err)

	require.NoError(t, orbital.Reconcile(mgr)(t.Context()))

	sentReq := <-captured
	assert.Equal(t, tp, sentReq.MetaData[orbital.LabelTraceparent],
		"TaskRequest.MetaData must carry the job's originating traceparent")
}

func TestReconcile_NoTraceLabels_NoTraceparentInMetaData(t *testing.T) {
	installOTel(t)
	db, store := createSQLStore(t)
	defer clearTables(t, db)
	repo := orbital.NewRepository(store)

	const expTarget = "target-1"
	captured := make(chan orbital.TaskRequest, 1)

	job, err := orbital.CreateRepoJob(repo)(t.Context(), orbital.Job{
		Status: orbital.JobStatusProcessing,
		// no trace labels
	})
	require.NoError(t, err)

	_, err = orbital.CreateRepoTasks(repo)(t.Context(), []orbital.Task{{
		JobID:  job.ID,
		Type:   "task-type",
		Target: expTarget,
		Status: orbital.TaskStatusCreated,
		ETag:   "etag",
	}})
	require.NoError(t, err)

	mgr, err := orbital.NewManager(repo, mockTaskResolveFunc(),
		orbital.WithTargets(map[string]orbital.TargetManager{
			expTarget: {Client: &captureInitiator{sent: captured}},
		}),
	)
	require.NoError(t, err)

	require.NoError(t, orbital.Reconcile(mgr)(t.Context()))

	sentReq := <-captured
	assert.Empty(t, sentReq.MetaData[orbital.LabelTraceparent],
		"MetaData must not carry a traceparent when job has no trace labels")
}

// --- Operator.doProcess: linked span from MetaData ---

func TestOperator_StartsLinkedSpanFromMetaData(t *testing.T) {
	sr := installOTel(t)

	tp, parentSC := buildTraceparent(t)

	const taskType = "linked-task"
	client := respondertest.NewResponder()
	o, err := orbital.NewOperator(orbital.TargetOperator{Client: client})
	require.NoError(t, err)

	require.NoError(t, o.RegisterHandler(taskType, func(_ context.Context, _ orbital.HandlerRequest, resp *orbital.HandlerResponse) {
		resp.Complete()
	}))

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go func() { _ = o.ListenAndRespond(ctx) }()

	client.NewRequest(orbital.TaskRequest{
		Type:     taskType,
		MetaData: orbital.MetaData{orbital.LabelTraceparent: tp},
	})
	client.NewResponse() // blocks until doProcess has fully returned (and span ended)

	// Find the span started by doProcess (named taskType) and verify its link.
	var linkFound bool
	for _, s := range sr.Ended() {
		if s.Name() != taskType {
			continue
		}
		for _, link := range s.Links() {
			if link.SpanContext.TraceID() == parentSC.TraceID() {
				linkFound = true
				break
			}
		}
	}
	assert.True(t, linkFound,
		"operator span %q must have a link to the originating trace ID %s", taskType, parentSC.TraceID())
}

func TestOperator_NoMetaData_PlainSpanWithNoLinks(t *testing.T) {
	sr := installOTel(t)

	const taskType = "plain-task"
	client := respondertest.NewResponder()
	o, err := orbital.NewOperator(orbital.TargetOperator{Client: client})
	require.NoError(t, err)

	require.NoError(t, o.RegisterHandler(taskType, func(_ context.Context, _ orbital.HandlerRequest, resp *orbital.HandlerResponse) {
		resp.Complete()
	}))

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go func() { _ = o.ListenAndRespond(ctx) }()

	client.NewRequest(orbital.TaskRequest{Type: taskType}) // no MetaData
	client.NewResponse()

	var found bool
	for _, s := range sr.Ended() {
		if s.Name() == taskType {
			assert.Empty(t, s.Links(), "span must have no links when MetaData carries no traceparent")
			found = true
			break
		}
	}
	assert.True(t, found, "process span %q not found in recorder", taskType)
}
