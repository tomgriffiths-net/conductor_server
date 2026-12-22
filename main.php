<?php
class conductor_server{
    private static array $jobs = [];
    private static bool $jobsModified = false;
    public static function init(){
        settings::set("jobsFile", "conductor/jobs.json", false);

        $jobsFile = settings::read('jobsFile');
        if(!is_string($jobsFile) || empty($jobsFile)){
            mklog(2, "Invalid jobs file configured");
        }
        elseif(!is_file($jobsFile)){
            files::mkFile($jobsFile, "[]", "w", false);
        }
    }

    /**
     * Calculates average job time and estimates, time left and jobs speed.
     * @param int $jobScope How many jobs to include in the average.
     * @return array An array containing a success boolean, job average time and speed/time left estimations, error message on failure.
     */
    public static function getJobTimes(int $jobScope=5):array{
        $filter = self::filterJobs();
        if(!$filter['success']){
            mklog(2, "Failed to get jobs");
            return [
                'success' => false,
                'error' => "Failed to get jobs"
            ];
        }

        $jobTimes = [];
        foreach($filter['jobs'] as $job){
            if(!isset($job['request_time']) || !is_int($job['request_time']) || !isset($job['completion_time']) || !is_int($job['completion_time'])){
                continue;
            }

            $timeTaken = $job['completion_time'] - $job['request_time'];

            $jobTimes[] = $timeTaken;
            if(count($jobTimes) > $jobScope){
                array_shift($jobTimes);
            }
        }

        if(empty($jobTimes)){
            return [
                'success' => false,
                'error' => "Failed to determine average job time"
            ];
        }

        $averageJobTime = round(math::average($jobTimes));
        $timeLeftEstimate = null;
        $finishTimeEstimate = "Unknown";
        $jobsPerDayEstimate = 0;

        if($filter['totals']['processing'] > 0){
            // Time for all pending jobs to complete add Time for currently processing jobs (on average, halfway done)
            $timeLeftEstimate = round((($averageJobTime * $filter['totals']['pending']) / $filter['totals']['processing']) + ($averageJobTime / 2));
            $finishTimeEstimate = date("Y-m-d H:i", time() + $timeLeftEstimate) . ":00";
            $jobsPerDayEstimate = round(86400 / ($averageJobTime / $filter['totals']['processing']));
        }

        return [
            'success' => true,
            'average_job_time' => $averageJobTime,
            'time_left_estimate' => $timeLeftEstimate,
            'finish_time_estimate' => $finishTimeEstimate,
            'jobs_per_day_estimate' => $jobsPerDayEstimate
        ];
    }
    /**
     * Filters jobs.
     * @param null|string $expression An optional filter expression. Available variables: count, taken, pending, processing, completed, successful, failed.
     * @param int $offset An optional start offset.
     * @param bool $recentFirst Weather to search recent jobs first.
     * @return array The jobs information.
     */
    public static function filterJobs(?string $expression=null, int $offset=0, bool $recentFirst=false):array{
        $response = ['success'=>false];

        if(is_string($expression) && !preg_match('/^(?=.+)[a-zA-Z_$()!][a-zA-Z0-9_\[\].\s$(),"\'&|!<>=+-]*$/', $expression)){
            $response['error'] = "Invalid filter expression";
            return $response;
        }

        $jobs = self::$jobs;

        $filtered = [];
        $matches = 0;
        $totals = [
            'totaljobs' => count($jobs),
            'taken' => 0,
            'pending' => 0,
            'processing' => 0,
            'completed' => 0,
            'successful' => 0,
            'failed' => 0
        ];

        if($recentFirst){
            $jobs = array_reverse($jobs);
        }

        foreach($jobs as $jobnum => $job){
            $jobnum++; //Remove starting at 0
            try{
                $count = count($filtered);
                $taken = ($job['completed'] !== false || $job['requested'] !== false || $job['return'] !== null);
                $pending = !$taken;
                $processing = ($taken && !$job['completed']);
                $completed = ($job['completed'] && $job['requested'] && $job['return'] !== null);
                $successful = ($job['completed'] && $job['return'] && (!isset($job['finish_function']) || $job['finish_function_return']));
                $failed = ($job['completed'] && !$successful);

                if($taken){$totals['taken']++;}
                if($pending){$totals['pending']++;}
                if($processing){$totals['processing']++;}
                if($completed){$totals['completed']++;}
                if($successful){$totals['successful']++;}
                if($failed){$totals['failed']++;}

                if(is_string($expression)){
                    if(eval('return (' . $expression . ');')){
                        $matches++;
                        if(($count + 1) > $offset){
                            $filtered[] = $job;
                        }
                    }
                }
                else{
                    $filtered[] = $job;
                }
            }
            catch(\Error){
                continue;
            }
        }

        $response['success'] = true;
        $response['jobs'] = $filtered;
        $response['matches'] = $matches;
        $response['totals'] = $totals;
        return $response;
    }

    /**
     * Gets the next available job.
     * @param string $name The name of the requester.
     * @param array $installedPackages An array of installed packages and their versions.
     * @return array The response with a success and job key if successful, the job array contains all the job information.
     */
    public static function getJob(array $installedPackages):array{
        $response = ['success'=>false];
        self::$jobsModified = true;

        foreach($installedPackages as $packageName => $packageVersion){
            if(!pkgmgr::isValidPackageId((string) $packageName)){
                $response['error'] = "ability package id is invalid: " . $packageName;
                return $response;
            }
            if(!pkgmgr::isValidVersion((string) $packageVersion)){
                $response['error'] = "ability package version is invalid: " . $packageName . ":" . $packageVersion;
                return $response;
            }
        }

        $name = self::callerName();

        $availableJob = null;
        foreach(self::$jobs as $job){
            if($job['completed'] !== false || $job['requested'] !== false || $job['return'] !== null){
                continue;
            }

            if(is_string($job['target'])){
                if($job['target'] !== $name){
                    continue;
                }
            }

            $requirementsMet = true;
            foreach($job['requirements'] as $requirement => $requirementVersion){
                if(version_compare(($installedPackages[$requirement] ?? "0.0.0"), $requirementVersion, "<")){
                    $requirementsMet = false;
                    continue;
                }
            }
            if(!$requirementsMet){
                continue;
            }
            
            $availableJob = $job;
            break;
        }

        if(!is_array($availableJob)){
            $response['message'] = "No jobs available";
            $response['success'] = true;
            return $response;
        }
        
        $response['job'] = $availableJob;
        $requestedId = $response['job']['id'];
        foreach(self::$jobs as &$job){
            if($job['id'] === $requestedId){
                $job['requested'] = true;
                $job['requested_by'] = $name;
                $job['request_time'] = time();
                break;
            }
        }

        mklog(1, "Sent job " . $response['job']['id'] . " to " . $name);

        $response['success'] = true;
        self::$jobsModified = true;
        return $response;
    }
    /**
     * Marks a requested job as finished.
     * @param string $jobId The job id to set to finished.
     * @param mixed $jobReturn The return of the job action.
     * @param bool $errorCompletingJob Weather there was an error completing the job.
     * @return array An array containing a success key and an error key for error messages on failure.
     */
    public static function finishJob(string $jobId, mixed $jobReturn, bool $errorCompletingJob):array{
        $response = ['success'=>false];

        foreach(self::$jobs as &$job){
            if($job['id'] !== $jobId){
                continue;
            }

            if($job['requested'] !== true){
                $response['error'] = "Job has not been requested yet";
                return $response;
            }
            if($job['completed'] !== false){
                $response['error'] = "Job already completed";
                return $response;
            }
            if($job['requested_by'] !== self::callerName()){
                $response['error'] = "You did not request this job";
                return $response;
            }

            $job['return'] = $jobReturn;
            $job['error_completing'] = $errorCompletingJob;
            $job['completed'] = true;
            $job['completion_time'] = time();

            if(isset($job['finish_function'])){
                if(is_string($job['finish_function']) && !empty($job['finish_function'])){
                    $finishReturn = null;
                    $finishError = false;
                    try{
                        mklog(1, "Running finish function for job " . $job['id']);
                        $finishReturn = eval('return ' . $job['finish_function'] . ';');
                    }
                    catch(Throwable $throwable){
                        $finishError = true;
                        $finishReturn = null;
                        mklog(2, "Error running finish function for job " . $job['id'] . ": " . explode("\n",$throwable)[0] . "\n");
                    }

                    $job['finish_function_return'] = $finishReturn;
                    $job['finish_function_error'] = $finishError;
                }
                else{
                    mklog(2, "Finish function for job " . $job['id'] . " is set but not valid");
                }
            }

            mklog(1, "Job " . $jobId . " completed");

            $response['success'] = true;
            self::$jobsModified = true;
            return $response;
        }
        unset($job);

        return [
            'success'=> false,
            'error' => "Job not found"
        ];
    }
    /**
     * Creates a job.
     * @param string $function The function string to be run.
     * @param array $requirements A list of required packages and package versions.
     * @param null|string $finishFunction An optional finish function the server runs when a job is completed.
     * @param null|string $target An optional target machine to send the job to.
     * @return array An array containing success boolean and a job id on success or error message on failure.
     */
    public static function addJob(string $function, array $requirements, ?string $finishFunction, ?string $target):array{
        $response = ['success'=>false];

        // The time in milliseconds, but always after the last job's: through communicator2 several jobs can be added within a millisecond.
        $id = (int) floor(microtime(true)*1000);
        $lastJob = end(self::$jobs);
        if(is_array($lastJob) && is_numeric($lastJob['id'] ?? null) && $id <= (int) $lastJob['id']){
            $id = (int) $lastJob['id'] + 1;
        }

        $job = [
            'id' => (string) $id,
            'completed' => false,
            'requested' => false,
            'requirements' => [],
            'target' => null,
            'action' => null,
            'return' => null,
            'error_completing' => null,
            'finish_function' => null,
            'finish_function_return' => null,
            'finish_function_error' => null
        ];
        
        if(empty(trim($function))){
            $response['error'] = "Function is empty";
            return $response;
        }
        $job['action'] = $function;

        if(is_string($finishFunction)){
            if(empty(trim($function))){
                $response['error'] = "Finish function is set but is empty";
                return $response;
            }
            $job['finish_function'] = $finishFunction;
        }

        foreach($requirements as $requirement => $version){
            if(!pkgmgr::isValidPackageId((string) $requirement) || !pkgmgr::isValidVersion((string) $version)){
                $response['error'] = "Invalid requirements data";
                return $response;
            }
        }
        $job['requirements'] = $requirements;

        if(is_string($target)){
            if(empty(trim($target))){
                $response['error'] = "Invalid target";
                return $response;
            }
            $job['target'] = $target;
        }

        self::$jobs[] = $job;

        mklog(1, "Job " . $job['id'] . " created");

        $response['job_id'] = $job['id'];
        $response['success'] = true;
        self::$jobsModified = true;
        return $response;
    }

    public  static function loadJobs():bool{
        $jobsFile = self::jobsFile();
        $json = json::readFile($jobsFile,false);
        if(is_array($json)){
            self::$jobs = $json;
        }
        return false;
    }
    public  static function saveJobs():bool{
        if(!self::$jobsModified){
            return true;
        }

        if(json::writeFile(self::jobsFile(), self::$jobs, true)){
            self::$jobsModified = false;
            return true;
        }
        return false;
    }
    private static function jobsFile():string{
        $setting = settings::read("jobsFile");
        if(is_string($setting) && !empty($setting)){
            return $setting;
        }
        return "conductor/jobs.json";
    }

    /**
     * How many jobs are waiting to be taken.
     */
    public static function numberOfJobs():int{
        $count = 0;
        foreach(self::$jobs as $job){
            if($job['completed'] === false && $job['requested'] === false && $job['return'] === null){
                $count++;
            }
        }
        return $count;
    }
    /**
     * The communicator2 name of whoever sent the call being answered, which jobs are given to (a job's target) and checked against
     * when they finish. A call from this PC that didn't go through the server (runLocal) gets this PC's name.
     */
    private static function callerName():string{
        $name = class_exists('communicator2_server', false) ? communicator2_server::context()?->name : null;
        return is_string($name) && $name !== "" ? $name : communicator2::getName();
    }

    /**
     * The calls conductor_server answers in communicator2_server, as conductor_server.<name>.
     * Clients on other PCs use getJob and finishJob, so these are allowed from anyone with the key.
     * @internal
     */
    public static function communicator2Handlers():array{
        return [
            'getJob' => fn(array $installedPackages) => self::getJob($installedPackages),
            'finishJob' => fn(string $jobId, mixed $jobReturn, bool $errorCompletingJob) => self::finishJob($jobId, $jobReturn, $errorCompletingJob),
            'addJob' => fn(string $function, array $requirements, ?string $finishFunction=null, ?string $target=null) => self::addJob($function, $requirements, $finishFunction, $target),
            'filterJobs' => fn(?string $expression=null, int $offset=0, bool $recentFirst=false) => self::filterJobs($expression, $offset, $recentFirst),
            'getJobTimes' => fn(int $jobScope=5) => self::getJobTimes($jobScope),
            'numberOfJobs' => fn() => self::numberOfJobs(),
        ];
    }
    /**
     * Loading the jobs when communicator2_server starts, saving them every 10 seconds when they changed, and when it stops.
     * @internal
     */
    public static function communicator2Tasks():array{
        return [
            ['type' => "startup", 'call' => [self::class, 'loadJobs']],
            ['type' => "repeat", 'interval' => 10, 'call' => [self::class, 'saveJobs']],
            ['type' => "shutdown", 'call' => [self::class, 'saveJobs']],
        ];
    }
}