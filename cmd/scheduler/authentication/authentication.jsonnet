// What the scheduler's callers may do (go/authentication/v2): the box's services, each presenting a server token
// signed with the platform's shared secret.
local scheduler(methods) = ['/malonaz.scheduler.scheduler_service.v1.SchedulerService/' + method for method in methods];
local grants(roles) = [{ role: role, scope: '*' } for role in roles];

{
  service_accounts: [
    // The scheduler itself: what onyx hands to its Start. It calls nothing.
    { id: 'scheduler-service' },
    // The dispatcher converges the queues of the methods its endpoints declare.
    { id: 'scheduler-dispatcher', grants: grants(['scheduler:queues']) },
    // tsunade's AgentService: its agents' schedules and one-off runs.
    { id: 'agent-service', grants: grants(['scheduler:schedules']) },
  ],
  roles: [
    { id: 'scheduler:queues', rules: [{ methods: scheduler(['CreateQueue', 'UpdateQueue', 'ListQueues']) }] },
    { id: 'scheduler:schedules', rules: [{ methods: scheduler([
      'CreateSchedule',
      'GetSchedule',
      'ListSchedules',
      'DeleteSchedule',
      'CreateJob',
      'GetJob',
      'ListJobs',
      'CancelJob',
    ]) }] },
    // Anyone asks what they could call.
    { id: 'public', rules: [{ methods: ['/malonaz.authentication.v2.AuthorizationService/TestMethods'] }] },
  ],
  public_roles: ['public'],
}
