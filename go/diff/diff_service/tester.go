package diff_service

import "context"

// TestStatus represents the evaluation state of required CI checks on a commit.
type TestStatus int

const (
	// TestStatusPending indicates required checks have not all completed yet.
	TestStatusPending TestStatus = iota
	// TestStatusPassed indicates all required checks completed successfully.
	TestStatusPassed
	// TestStatusFailed indicates one or more required checks failed.
	TestStatusFailed
)

// TestResult describes the outcome of evaluating CI checks on a commit.
type TestResult struct {
	Status  TestStatus
	Summary string
	Detail  string
}

// TestRequest describes a candidate commit to verify in the merge queue.
type TestRequest struct {
	Repository   string
	RepoDir      string
	TargetBranch string
	TestSHA      string
	JobID        string
}

// TestRun identifies an active CI test run started by a Tester.
type TestRun struct {
	Ref string
}

// Tester runs and polls CI checks for DiffService.LandDiff.
// Implementations can be swapped (e.g. GitHubCITester -> GoCITester) without changing the API.
type Tester interface {
	// HasPassed checks whether all required checks have already passed on commitSHA (0s CI fast-path).
	HasPassed(ctx context.Context, repository, commitSHA string) (TestResult, error)
	// Start initiates a CI test run for request.
	Start(ctx context.Context, request *TestRequest) (*TestRun, error)
	// Poll returns the current check status for an active test run.
	Poll(ctx context.Context, run *TestRun, request *TestRequest) (TestResult, error)
	// Cancel cleans up resources created by Start (e.g. temporary remote ref). Always invoked on exit.
	Cancel(ctx context.Context, run *TestRun, request *TestRequest) error
}

// NoopTester immediately reports all checks as passed. Intended only for local or SAT testing.
type NoopTester struct{}

func (NoopTester) HasPassed(context.Context, string, string) (TestResult, error) {
	return TestResult{Status: TestStatusPassed, Summary: "noop tester passed"}, nil
}

func (NoopTester) Start(context.Context, *TestRequest) (*TestRun, error) {
	return &TestRun{}, nil
}

func (NoopTester) Poll(context.Context, *TestRun, *TestRequest) (TestResult, error) {
	return TestResult{Status: TestStatusPassed, Summary: "noop tester passed"}, nil
}

func (NoopTester) Cancel(context.Context, *TestRun, *TestRequest) error {
	return nil
}
