# conductor_server
This is a package for PHP-CLI that hosts a server for handing out jobs for other computers to complete, see https://www.tomgriffiths.net/php-cli/package-docs/conductor_server.html for function defenitions.

It runs inside communicator2_server, which loads the jobs when it starts and saves them every 10 seconds and when it stops.
Its calls are conductor_server.getJob, finishJob, addJob, filterJobs, getJobTimes and numberOfJobs. Clients (conductor_client 2.0.0 or newer) use getJob and finishJob from other PCs, with the communicator2 key of this PC. A job's target is the communicator2 name of the PC that should do it.

# Settings
- **jobsFile**: Specifies where to store the jobs information, expects string, default of "conductor/jobs.json".
