# Author: fujiacheng
# Date: 2025-02-11
from dataclasses import dataclass, field
from typing import List, Generator, Optional
from snakemake_interface_executor_plugins.executors.base import SubmittedJobInfo
from snakemake_interface_executor_plugins.executors.remote import RemoteExecutor
from snakemake_interface_executor_plugins.settings import (
    ExecutorSettingsBase,
    CommonSettings,
)
import stat
import asyncssh
from snakemake_interface_executor_plugins.jobs import (
    JobExecutorInterface,
)
from snakemake_interface_common.exceptions import WorkflowError  # noqa
from snakemake_interface_executor_plugins.utils import (
    encode_target_jobs_cli_args,
    format_cli_arg,
    join_cli_args,
)

from random import random
from concurrent.futures import ThreadPoolExecutor, wait, as_completed

# Huawei ecs
from huaweicloudsdkcore.auth.credentials import BasicCredentials
from huaweicloudsdkecs.v2.region.ecs_region import EcsRegion
from huaweicloudsdkcore.exceptions import exceptions
from huaweicloudsdkecs.v2 import *
from pprint import pprint
import obs
from snakemake_interface_storage_plugins.storage_object import retry_decorator

from snakemake_plugin_common.utils import Configs, decrypto, encrypto, generate_random_letters
import argparse
from subprocess import Popen, PIPE
from snakemake import logging
import sys
from os.path import exists, isfile, isdir, dirname, basename, expanduser, commonpath, abspath, realpath, splitext
from os import makedirs, listdir
import os
import yaml
from yaml import FullLoader
from multiprocessing import cpu_count
import re
from time import sleep, asctime
from uuid import uuid4
import asyncio
from urllib.parse import urlparse
import psutil
from hashlib import sha256, md5

# Optional:
# Define additional settings for your executor.
# They will occur in the Snakemake CLI as --<executor-name>-<param-name>
# Omit this class if you don't need any.
# Make sure that all defined fields are Optional and specify a default value
# of None or anything else that makes sense in your case.
@dataclass
class ExecutorSettings(ExecutorSettingsBase):
    access_key_id: Optional[str] = field(
        default=None,
        metadata={
            "help": "Huawei ECS Access Key ID",
            "env_var": True,
            "required": True,
        },
    )
    secret_access_key: Optional[str] = field(
        default=None,
        metadata={
            "help": "Huawei ECS Secret Access Key",
            "env_var": True,
            "required": True,
        },
    )
    region: Optional[str] = field(
        default="cn-north-9",
        metadata={
            "help": "Huawei ECS region",
            "required": True,
        },
    )
    sys_image_id: Optional[str] = field(
        default=None,
        metadata={
            "help": "Huawei ECS system image id",
            "required": False,
        },
    )    
 
    def __post_init__(self):
        cred_path = os.path.expanduser("~fujch/.akskconfig")
        if os.path.exists(cred_path):
            cred = Configs(cred_path).Defaults

        if self.access_key_id is None:
            self.access_key_id = encrypto(cred.ak)

        if self.secret_access_key is None:
            self.secret_access_key = encrypto(cred.sk)

        if self.region is None:
            self.region = cred.region
            
    #myparam: Optional[int] = field(
    #    default=None,
    #    metadata={
    #        "help": "Some help text",
    #        # Optionally request that setting is also available for specification
    #        # via an environment variable. The variable will be named automatically as
    #        # SNAKEMAKE_<executor-name>_<param-name>, all upper case.
    #        # This mechanism should only be used for passwords and usernames.
    #        # For other items, we rather recommend to let people use a profile
    #        # for setting defaults
    #        # (https://snakemake.readthedocs.io/en/stable/executing/cli.html#profiles).
    #        "env_var": False,
    #        # Optionally specify a function that parses the value given by the user.
    #        # This is useful to create complex types from the user input.
    #        "parse_func": ...,
    #        # If a parse_func is specified, you also have to specify an unparse_func
    #        # that converts the parsed value back to a string.
    #        "unparse_func": ...,
    #        # Optionally specify that setting is required when the executor is in use.
    #        "required": True,
    #    },
    #)


# Required:
# Specify common settings shared by various executors.
common_settings = CommonSettings(
    # define whether your executor plugin executes locally
    # or remotely. In virtually all cases, it will be remote execution
    # (cluster, cloud, etc.). Only Snakemake's standard execution
    # plugins (snakemake-executor-plugin-dryrun, snakemake-executor-plugin-local)
    # are expected to specify False here.
    non_local_exec=True,
    # Whether the executor implies to not have a shared file system
    implies_no_shared_fs=False, # 原False
    # whether to deploy workflow sources to default storage provider before execution
    # before run, snakemake resources will be uploaded to storage
    job_deploy_sources=True, # 原True
    # whether arguments for setting the storage provider shall be passed to jobs
    pass_default_storage_provider_args=True,
    # whether arguments for setting default resources shall be passed to jobs
    pass_default_resources_args=True,
    # whether environment variables shall be passed to jobs (if False, use
    # self.envvars() to obtain a dict of environment variables and their values
    # and pass them e.g. as secrets to the execution backend)
    pass_envvar_declarations_to_cmd=True,
    # whether the default storage provider shall be deployed before the job is run on
    # the remote node. Usually set to True if the executor does not assume a shared fs
    # precommand will install storage packages
    auto_deploy_default_storage_provider=False, # 原True
    # specify initial amount of seconds to sleep before checking for job status
    init_seconds_before_status_checks=30,
)


# Required:
# Implementation of your executor
class Executor(RemoteExecutor):
    def __post_init__(self):
        # print("Create BCC Executor!")
        # access workflow
        # print(self.workflow)
        # access executor specific settings
        # print(self.workflow.executor_settings)

        # IMPORTANT: in your plugin, only access methods and properties of
        # Snakemake objects (like Workflow, Persistence, etc.) that are
        # defined in the interfaces found in the
        # snakemake-interface-executor-plugins and the
        # snakemake-interface-common package.
        # Other parts of those objects are NOT guaranteed to remain
        # stable across new releases.

        # To ensure that the used interfaces are not changing, you should
        # depend on these packages as >=a.b.c,<d with d=a+1 (i.e. pin the
        # dependency on this package to be at least the version at time
        # of development and less than the next major version which would
        # introduce breaking changes).

        # In case of errors outside of jobs, please raise a WorkflowError
        self.mgbashProperties = Configs(expanduser("~/.mgbash/userConfig.properties")).Defaults
        self.storage_provider_settings = self.workflow.storage_provider_settings[self.workflow.storage_settings.default_storage_provider].get_settings()
        self.prefix1 = self.workflow.storage_settings.local_storage_prefix
        self.prefix2 = self.workflow.storage_settings.default_storage_provider
        self.sys_image_id = self.workflow.executor_settings.sys_image_id
        if self.prefix1.is_absolute():
            self.pwd = ""
        else:
            self.pwd = "$(pwd)" + "/"

        self.snakefile_basename = basename(self.get_snakefile())
        self.snakefile_dirname  = basename(dirname(self.get_snakefile()))
        # self.snakefile_basename_prefix, self.snakefile_basename_suffix = splitext(self.snakefile_basename)
        # self.snakefile_basename_prefix_format = self.snakefile_basename_prefix.replace("-", "_")

        # print("self.workflow.storage_settings.assume_common_workdir: ",self.workflow.storage_settings.assume_common_workdir)
        # print("self.workflow.main_snakefile: ", self.workflow.main_snakefile)
        # print("self.get_snakefile: ", self.get_snakefile())
        credentials = BasicCredentials(decrypto(self.storage_provider_settings.access_key_id), decrypto(self.storage_provider_settings.secret_access_key))
        self.ecs_client = EcsClient.new_builder() \
            .with_credentials(credentials) \
            .with_region(EcsRegion.value_of(self.storage_provider_settings.region)) \
            .build()
        # self.query = query
        self.storage_client = obs.ObsClient(access_key_id=decrypto(self.storage_provider_settings.access_key_id), secret_access_key=decrypto(self.storage_provider_settings.secret_access_key), server=self.storage_provider_settings.endpoint)
        self.logpath = f"tos://magigene-bash/user-data/{self.mgbashProperties.username}({self.mgbashProperties.userId})/logs"
        self.remote_script_dir = ".snakemake/remote-scripts"
        makedirs(self.remote_script_dir, exist_ok=True)

    def run_jobs(self, jobs: List[JobExecutorInterface]):
        asyncio.run(self.async_run_with_mgbash(jobs))


    async def async_run_with_mgbash(self, jobs: List[JobExecutorInterface]):
        command_memory_usage = 300 * 1024 * 1024 * 2
        jobs_is_not_empty = True
        start = 0
        end = len(jobs)
        while jobs_is_not_empty:
            # 获取剩余内存
            memory_info = psutil.virtual_memory()
            available_memory = memory_info.available
            # 计算可以并发的子命令个数
            max_concurrent_commands = (available_memory // command_memory_usage)
            if max_concurrent_commands == 0:
                max_concurrent_commands = 1
            if max_concurrent_commands > 10:
                max_concurrent_commands = 10
            remain_jobs = end - start
            self.logger.info(f"Available memory: {available_memory} bytes, maximum concurrent workers will not exceed: {max_concurrent_commands}, remaining ready job number: {remain_jobs}.")

            p = start + max_concurrent_commands
            tasks = [ self.run_job(job) for job in jobs[start: p] ]
            if p >= end:
                jobs_is_not_empty = False
            else:
                start = p

            result = await asyncio.gather(*tasks, return_exceptions=True)
            for r in result:
                if isinstance(r, Exception):
                    raise WorkflowError(r)
            await asyncio.sleep(round(random() * 3, 2))

    @retry_decorator 
    async def run_job(self, job: JobExecutorInterface):
        # Implement here how to run a job.
        # You can access the job's resources, etc.
        # via the job object.
        # After submitting the job, you have to call
        # self.report_job_submission(job_info).
        # with job_info being of type
        # snakemake_interface_executor_plugins.executors.base.SubmittedJobInfo.
        # If required, make sure to pass the job's id to the job_info object, as keyword
        # argument 'external_job_id'.
        # print(self.format_job_exec(job))
        # exec_job = self.format_job_exec(job)
        #print("self.get_jobname(job): ",self.get_jobname(job))
        #print("self.get_jobscript(job): ",self.get_jobscript(job))
        #print("job.properties(): ",job.properties())
        #print("job.__dict__: ",job.__dict__)
        #print("job.output: ",job.output)
        #for i in job.input:
        #    print(dir(i))
        #print("job.input: ", job.input)
        #print("dir(job): ", dir(job))
        # print(dir(job.resources))
        #print("vars(job): ", vars(job))
        #print("job.shellcmd: ", job.shellcmd)
        #print("job.threads: ", job.threads)
        #print("job.resources: ", job.resources._cores, type(job.resources))
        #print("job.resources has attr: ", hasattr(job.resources, "fujch"))
        #print("job.resources.database: ", job.resources.database)
        #print("job.params: ", job.params)
        #print("job.storage_input: ", list(job.storage_input))
        #print("job.storage_output: ", list(job.storage_output))
        #print("job.local_input: ", list(job.local_input))
        #print("job.local_output: ", list(job.local_output))
        #print(type(job.params))
        #print(dict(job.params))
        #print("job.rule: ", job.rule)
        #print(str(job.rule) == 'worker1')
        #print("job.rules: ", job.rules) 
        #print("job.inputsize: ", await job.inputsize())
        #for i in dir(job):
        #    try:
        #        print(f"{i}: {getattr(job, i)}")
        #    except:
        #        continue
        # import sys
        # sys.exit()
        #for i in job.output:
        #    print(type(i))
        #    # for j in dir(i):
        #        # inspect_object(j)
        #    import sys
        #    sys.exit()
        # for i in job.output:
        #     print(f"{i} isdir: ", i.is_directory)
        try:
            middle_str = re.search(r"snakejob\.(.+)\.sh", self.get_jobname(job)).group(1)
        except AttributeError:
            middle_str = self.get_jobname(job)

        if not job.is_group():
            self.logger.debug(f"middle_str: {middle_str}")
            self.logger.debug(f"job: {job.is_run} {job.is_shell}")
            if job.is_shell:
                jn = self.mgbashProperties.username + job.shellcmd.strip()
            else:
                jn = self.mgbashProperties.username + generate_random_letters(10)
            remote_jobname = middle_str + "." + sha256(jn.encode()).hexdigest()[0:8] # generate_random_letters(5)
        else:
            remote_jobname = middle_str.split(".")[0].split("_")[0] + "." + middle_str.split(".")[-1]
        
        try:
            jobid, serverid = None, None
            content = self.my_write_jobscript(job, remote_jobname)
            p = await asyncio.create_subprocess_shell(
            content,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE
            )
            stdout, stderr = await p.communicate()
            stdout = stdout.decode('utf-8').strip("\n")
            stderr = stderr.decode('utf-8').strip("\n")
            temp_info = stdout.split("\n") + stderr.split("\n")
            info = []
            for tinfo in temp_info:
                if (len(tinfo) != 0) and (not tinfo.isspace()):
                    info.append(tinfo)
            job.log_info() # job 信息
            if re.search(r"^jobId:\[([A-Za-z0-9\-]+)\],创建服务器\[([A-Za-z0-9\-,\s]+)\]成功$", info[0]):
                jobid, serverid = re.search(r"^jobId:\[([A-Za-z0-9\-]+)\],创建服务器\[([A-Za-z0-9\-,\s]+)\]成功$", info[0]).group(1, 2)
                self.logger.debug(f"Remote Command: {content}")
                self.logger.info(f"JobID: {jobid}")
                self.logger.info(f"ServerID: {serverid}")
            elif re.search(r"^已存在结果文件(.+)不启动任务$", info[0]):
                self.logger.error("Stop using mgbash `-r` option.")
            elif re.search(r"^没有找到合适的规格$", info[0]):
                self.logger.error(f"No servers found that match the specifications.\nRemote Command: {content}\n")
            else:
                self.logger.error(f"Check command: {content}\nlog: {info[0]}")
        except WorkflowError as e:
            job.log_info() # job 信息
            self.logger.error(e)
        finally:
            self.report_job_submission(
                SubmittedJobInfo(
                    job=job,
                    external_jobid=ExternalJobID(jobid, serverid),
                )
            )

    def my_get_job_args(self, job: JobExecutorInterface, **kwargs):
        unneeded_temp_files = list(self.workflow.dag.get_unneeded_temp_files(job))
        return join_cli_args(
            [
                format_cli_arg(
                    "--target-jobs", encode_target_jobs_cli_args(job.get_target_spec())
                ),
                # Restrict considered rules for faster DAG computation.
                # This does not work for updated jobs because they need
                # to be updated in the spawned process as well.
                format_cli_arg(
                    "--allowed-rules",
                    job.rules,
                    quote=False,
                    skip=job.is_updated,
                ),
                # Ensure that a group uses its proper local groupid.
                format_cli_arg("--local-groupid", job.jobid, skip=not job.is_group()),
                format_cli_arg("--cores", "$(nproc)"),
                format_cli_arg("--attempt", job.attempt),
                # format_cli_arg("--force-use-threads", not job.is_group()),
                format_cli_arg(
                    "--unneeded-temp-files",
                    unneeded_temp_files,
                    skip=not unneeded_temp_files,
                ),
                self.get_resource_declarations(job),
            ]
        )



    def my_format_job_exec(self, job: JobExecutorInterface) -> str:
        prefix = self.get_job_exec_prefix(job)
        if prefix:
            prefix += " &&"
        suffix = self.get_job_exec_suffix(job)
        if suffix:
            suffix = f"&& {suffix}"
        general_args = self.workflow.spawned_job_args_factory.general_args(
            executor_common_settings=self.common_settings
        )
        precommand = self.workflow.spawned_job_args_factory.precommand(
            executor_common_settings=self.common_settings
        )
        #if not job.is_group():
        #    if job.is_shell:
        #        remote_executor = "command-wrapper"
        #    else:
        #        remote_executor = "command-wrapper" # "local"
        #else:
        #    remote_executor = "command-wrapper"
        remote_executor = "local"
        if precommand:
            precommand += " --local-storage-prefix /usr/local/workflow/sources &&"
        # 去掉--configfiles
        general_args = re.sub(r"--configfiles \S+", "", general_args)
        if "--configfiles" in general_args:
            logger.warning("Arg of '--configfiles' were not removed.")
        self.logger.debug(f"General_args after remove --configfiles: {general_args}")
        #

        # some useful args not passed
        if self.workflow.execution_settings.keep_going:
            some_useful_args = "--keep-going"
        else:
            some_useful_args = ""
        # 
        
        # pull docker image
        if hasattr(job.resources, "docker_image"):
            pull_image = f"pullImage.py {job.resources.docker_image} --max_retries 5 &&"
        else:
            pull_image = ""
        # 

        args = join_cli_args(
            [
                prefix, #
                self.get_envvar_declarations(), # export SNAKEMAKE_STORAGE_HuaweiTOS_ACCESS_KEY_ID=...
                f"""mkdir -p /mnt/sfs_turbo && mount -t nfs -o vers=3,nolock,actimeo=3600 172.16.204.158:/ /mnt/sfs_turbo && mkdir -p {self.pwd}{self.prefix1} && mountpoint -q {self.pwd}{self.prefix1} || mount $(mount | grep " /mnt/data0 " | awk '{{print $1}}') {self.pwd}{self.prefix1} 2>/dev/null || true &&""",
                "umount /mnt/data0 || true &&",
                # "mgbash pdownload -s snakemake/sources -t /usr/local/workflow/sources &&",
                "export PATH=/usr/local/workflow/mambaforge/envs/snakemake/bin/:/usr/local/workflow/bin:$PATH &&",
                f"mkdir -p {self.pwd}{self.prefix1}/{self.prefix2} &&", # "cd {self.pwd}{self.prefix1}/{self.prefix2} &&",
                precommand, # pip install & deploy,
                pull_image,
                "python3", # python
                "-m snakemake", # -m snakemake
                format_cli_arg("--snakefile", f"/usr/local/workflow/sources/{self.snakefile_dirname}/{self.snakefile_basename}"), # --snakefile workflow.smk
                f"--executor {remote_executor}",
                self.my_get_job_args(job), # --target-jobs 'worker1:' --allowed-rules 'worker1' --cores 16 --attempt 1 --force-use-threads
                general_args, # --force --target-files-omit-workdir-adjustment...
                self.additional_general_args(), # []
                format_cli_arg("--mode", self.get_exec_mode().item_to_choice()), # --mode remote
                format_cli_arg(
                    "--local-groupid",
                    self.workflow.group_settings.local_groupid,
                    skip=self.job_specific_local_groupid,
                ), #
                suffix, #
                some_useful_args,
            ]
        )
        return args
    
    def my_write_jobscript(self, job: JobExecutorInterface, remote_jobname):
        cores = job.resources.cores if hasattr(job.resources, "cores") else 2
        database = job.resources.database if hasattr(job.resources, "database") else ""
        mem_gb = job.resources.mem_gb if hasattr(job.resources, "mem_gb") else cores * 2
        disk_gb = job.resources.disk_gb if hasattr(job.resources, "disk_gb") else 0
        command_prefix = f"{job.resources.command_prefix} && " if hasattr(job.resources, "command_prefix") else ""
        command_suffix = f" && {job.resources.command_suffix}" if hasattr(job.resources, "command_suffix") else ""
        if hasattr(job.resources, "spec"):
            spec = job.resources.spec.split()
            # 覆盖cores, mem_gb, disk_gb
            if len(spec) == 2:
                cores, mem_gb = spec
            elif len(spec) >= 3:
                cores, mem_gb, disk_gb = spec[:3]  # 取前3个元素
            else:
                raise WorkflowError("Value of spec in resources must contain at least 2 elements.")
        if job.is_group():
            if not isinstance(database, str):
                raise WorkflowError("In job grouping mode, value of database in resources must be string.")
            cores, mem_gb = find_spec(cores, mem_gb)
            if cores > 64:
                cores = 64
                mem_gb = 128
            if mem_gb > 128:
                cores = 64
                mem_gb = 256
            if disk_gb > 500:
                disk_gb = 500

        mgbashParams = ""
        if disk_gb:
            mgbashParams += f"-dist_data {disk_gb} "
        if database or (database == 0):
            mgbashParams += f"-with_database {database} "


        exec_job = self.my_format_job_exec(job)

        try:
            content = self.jobscript.format(
                properties=job.properties(),
                exec_job=exec_job,
            )
        except KeyError as e:
            if self.is_default_jobscript:
                raise e
            else:
                raise WorkflowError(
                    "Error formatting custom jobscript "
                    f"{self.jobscript}: value for {e} not found.\n"
                    "Make sure that your custom jobscript is defined as "
                    "expected."
                )
       
        remote_cmd_path = f"{self.remote_script_dir}/.{remote_jobname}.cmd.sh"
        mgbash_script_path = f"{self.remote_script_dir}/{remote_jobname}.sh"
        # wrapper 1
        remote_cmd = f"{command_prefix}{content}{command_suffix}"
        
        # wrapper 2
        if self.sys_image_id:
            sys_image_str = f" -i {self.sys_image_id}"
        else:
            sys_image_str = ""
        mgbash_script = f'''mgbash run{sys_image_str} -t {cores} -m {mem_gb} -n {remote_jobname} {mgbashParams} -s {remote_cmd_path}'''

        self.logger.debug(f"Command of running mgbash:\n{mgbash_script}")
        with open(mgbash_script_path, "w") as f1, open(remote_cmd_path, "w") as f2:
            print(mgbash_script, file=f1)
            print(remote_cmd, file=f2)
        # os.chmod(mgbash_script_path, os.stat(mgbash_script_path).st_mode | stat.S_IXUSR | stat.S_IRUSR)
        return mgbash_script


    @retry_decorator
    async def list_all_instances(self, all_serverid: list):
        instances_status = {}
        # from pprint import pprint
        # grouped_serverid = group_near(all_serverid)
        # for this_round_serverid in grouped_serverid:
        #     request = ListCloudServersRequest()
        #     request.id = this_round_serverid
        #     res = await asyncio.to_thread(self.ecs_client.list_cloud_servers, request)
        #     # pprint(res)
        #     for instance in res.servers:
        #         instances_status[instance.id] = instance.status
        #     await asyncio.sleep(0.2)
        if all_serverid:
            request = ListCloudServersRequest()
            request.limit = 100
            request.id = all_serverid
            while True:
                response = await asyncio.to_thread(self.ecs_client.list_cloud_servers, request)
                for instance in response.servers:
                    instances_status[instance.id] = instance.status
                if response.servers_links:
                    request.marker=r.id
                else:
                    break
        return instances_status

    @retry_decorator
    async def get_unknown_status(self, external_jobid):
        if external_jobid.serverid is None:
            ret = dict()
        _logPath = f"{self.logpath}/{external_jobid.jobid}/std.log"
        bucket_name, object_key = self.parse_url(_logPath)
        if await self.fileExists(_logPath):
            ret = await self.get_run_status(external_jobid.serverid, bucket_name, object_key)
        else:
            # 再查一遍
            await asyncio.sleep(0.5)
            request = ListCloudServersRequest()
            request.id = [external_jobid.serverid]
            res = await asyncio.to_thread(self.ecs_client.list_cloud_servers, request)
            for instance in res.servers:
                if instance.status == "DELETED":
                    if await self.fileExists(_logPath):
                        ret = await self.get_run_status(external_jobid.serverid, bucket_name, object_key)
                    else:
                        ret = {external_jobid.serverid: "UnfinishedAndGone"}
                else:
                    ret = {external_jobid.serverid: instance.status}
        return ret
    
    async def get_run_status(self, serverid, bucket_name, object_key):
        response = await asyncio.to_thread(self.storage_client.getObject, bucket_name, object_key, loadStreamInMemory=True)
        if response.status >= 300:
            raise WorkflowError(response)
        a = response.body.buffer.decode('utf-8')
        if re.search(r"执行run函数失败", a, re.S):
            ret = {serverid: "Failed"}
        elif re.search(r"执行run函数成功", a, re.S):
            ret = {serverid: "Successful"}
        else:
            ret = {serverid: "FinishedButUnknown"}
        return ret
    
    async def check_active_jobs(
        self, active_jobs: List[SubmittedJobInfo]
    ) -> Generator[SubmittedJobInfo, None, None]:
        # Check the status of active jobs.

        # You have to iterate over the given list active_jobs.
        # If you provided it above, each will have its external_jobid set according
        # to the information you provided at submission time.
        # For jobs that have finished successfully, you have to call
        # self.report_job_success(active_job).
        # For jobs that have errored, you have to call
        # self.report_job_error(active_job).
        # This will also take care of providing a proper error message.
        # Usually there is no need to perform additional logging here.
        # Jobs that are still running have to be yielded.
        #
        # For queries to the remote middleware, please use
        # self.status_rate_limiter like this:
        #
        # async with self.status_rate_limiter:
        #    # query remote middleware here
        #
        # To modify the time until the next call of this method,
        # you can set self.next_sleep_seconds here.
        # print("using check_active_jobs function!!!")
        # 华为云实例状态: ACTIVE", "BUILD", "ERROR", "HARD_REBOOT", "MIGRATING", "REBOOT", "REBUILD", "RESIZE", "REVERT_RESIZE", "SHUTOFF", "VERIFY_RESIZE", "DELETED", "SHELVED", "SHELVED_OFFLOADED", "UNKNOWN
        UNFINISHED_STATES = ["ACTIVE", "BUILD", "HARD_REBOOT", "MIGRATING", "REBOOT", "REBUILD", 
                             "RESIZE", "REVERT_RESIZE", "VERIFY_RESIZE", "SHELVED", "SHELVED_OFFLOADED"]
        ERROR_STATES = [ # TODO: really call `error_callback` on this?
            "SHUTOFF",
            "ERROR",
            "DELETED",
            "UNKNOWN",
            "UnfinishedAndGone",
            "FinishedButUnknown",
            "STARTFAILED"
        ]
        none_status = {x.external_jobid.serverid:"STARTFAILED" for x in active_jobs if x.external_jobid.serverid is None}
        instances_status = await self.list_all_instances([x.external_jobid.serverid for x in active_jobs if x.external_jobid.serverid is not None])
        instances_status.update(none_status)
        self.logger.debug(f"instance_status1: {instances_status}") 
        # 是否有没有获取到的, 可能已经成功释放，或者是未知原因消失，或者是未查询到的，或者状态为DELETED
        missed = len(instances_status) < len(active_jobs)
        if missed or ("DELETED" in instances_status.values()):
            if missed:
                await asyncio.sleep(5)
            all_unknown_tasks = []
            for x in active_jobs:
                if x.external_jobid.serverid not in instances_status:
                    self.logger.debug(f"missed: {x.external_jobid}")
                    all_unknown_tasks.append(self.get_unknown_status(x.external_jobid))
                elif instances_status[x.external_jobid.serverid] == "DELETED":
                    self.logger.debug(f"deleted: {x.external_jobid}")
                    all_unknown_tasks.append(self.get_unknown_status(x.external_jobid))
            grouped_unknown_tasks = group_near(all_unknown_tasks)
            for tasks in grouped_unknown_tasks:
                ret = await asyncio.gather(*tasks, return_exceptions=True)
                for r in ret:
                    if isinstance(r, Exception):
                        raise WorkflowError(r)
                    else:
                        instances_status.update(r)
                await asyncio.sleep(0.2)
        # 
        self.logger.debug(f"instance_status2: {instances_status}")
        err_jobid = {}
        for j in active_jobs:
            try:    
                state = instances_status[j.external_jobid.serverid]
            except KeyError as e:
                raise WorkflowError(f"Instance status is unknown. {e}")

            if state in UNFINISHED_STATES:
                 self.logger.debug(
                    "[ECS] State of task '{id}': {state}".format(
                        id=j.external_jobid, state=state
                    )
                 )               
                 yield j

            elif state == "Successful":
                self.logger.debug(
                    "[ECS] State of task '{id}': {state}".format(
                        id=j.external_jobid, state=state
                    )
                )
                self.report_job_success(j)

            else:
                self.logger.debug(
                   "[ECS] State of task '{id}': {state}".format(
                       id=j.external_jobid, state=state
                   )
                )
                if j.external_jobid.jobid is not None:
                    err_jobid[j.external_jobid.jobid] = j
                self.report_job_error(j)
        if err_jobid:
            download_tasks = []
            download_files = []
            for jid in err_jobid:
                rule_name = err_jobid[jid].job.name[0:30]
                # wc_dict = err_jobid[jid].wildcards_dict
                # if wc_dict:
                #     wc_dict = { k:v for k, v in err_jobid[jid].wildcards_dict.items() if "/" not in v}
                #     wc_str = "-".join(wc_dict.values())
                #     if wc_str:
                #         identity_name = f"{rule_name}/{wc_str}/"
                #     else:
                #         identity_name = f"{rule_name}/{jid}/"
                # else:
                #     identity_name = rule_name
                identity_name = f"{rule_name}/{jid}"
                makedirs(f"error_jobs/{identity_name}", exist_ok=True)
                for lg in ["err.log", "std.log"]:
                    _bucket, _key = self.parse_url(f"{self.logpath}/{jid}/{lg}")
                    download_files.append(f"error_jobs/{identity_name}/{lg}")
                    download_tasks.append(asyncio.to_thread(self.storage_client.downloadFile, _bucket, _key, f"error_jobs/{identity_name}/{lg}", 1024 * 10, 1, True))
            download_tasks = group_near(download_tasks)
            for dt in download_tasks:
                ret = await asyncio.gather(*dt, return_exceptions=True)
                for r in ret:
                    if isinstance(r, Exception):
                        self.logger.warning(r)
                await asyncio.sleep(0.2)
            for f in download_files:
                os.chmod(f, 0o644)
                                                     
    def cancel_jobs(self, active_jobs: List[SubmittedJobInfo]):
        # Cancel all active jobs.
        # This method is called when Snakemake is interrupted.
        # print("Running cancel_jobs!!!")
        with self.lock:
            if len(active_jobs) > 0:
                self.logger.info(f"Cancel active jobs (Total: {len(active_jobs)}). This may take some time.")
                asyncio.run(self.run_cancel(active_jobs))
    
    @retry_decorator             
    async def run_cancel(self, active_jobs):
        await asyncio.sleep(30) # 华为云创建服务器是异步的，需要等待一下再取消
        instances_status = await self.list_all_instances([x.external_jobid.serverid for x in active_jobs])
        if (len(instances_status) < len(active_jobs)) or ("BUILD" in instances_status.values()):
            await asyncio.sleep(20) # "BUILD"状态可能无法释放，等待
        request = NovaDeleteServerRequest()
        request.server_id = [x.external_jobid.serverid for x in active_jobs]
        await asyncio.to_thread(self.ecs_client.nova_delete_server, request)
        for j in active_jobs:
            self.logger.warning(f"Instance {j.external_jobid} released.")

    def parse_url(self, url, glob=False):
        parsed = urlparse(url)
        scheme = parsed.scheme
        bucket = parsed.netloc
        key = parsed.path.lstrip("/")
        return bucket, key
    
    @retry_decorator
    async def fileExists(self, query) -> bool:
        bucket, key = self.parse_url(query)
        try:
            resp = await asyncio.to_thread(self.storage_client.getObjectMetadata, bucket, key)
            if resp.status < 300:
                ret = True
            else:
                ret = False
        except Exception as e:
            raise WorkflowError(e)
        return ret


class ExternalJobID(dict):
    
    def __init__(self, jid, sid):
        super().__init__()
        self.jobid = jid
        self.serverid = sid

    def __getattr__(self, key):
        try:
            return self[key]
        except KeyError:
            raise AttributeError(f"'ExternalJobID' object has no attribute '{key}'")

    def __setattr__(self, key, value):
        self[key] = value

    def __delattr__(self, key):
        try:
            del self[key]
        except KeyError:
            raise AttributeError(f"'ExternalJobID' object has no attribute '{key}'")
    
    def __str__(self):
        return self.__repr__() 
    
    def __repr__(self):
        return f"JobID: {self.jobid} -- ServerID: {self.serverid}"

def group_near(elements, group_size = 10):
    # 华为云ecs几个API默认最小的当页展示不超过10个，建议group_size不超过10
    n = len(elements)
    from math import ceil
    group_count = ceil(n / group_size)
    result = []
    if group_count > 0:
        avg_size = n // group_count
        extra = n % group_count
        idx = 0
        for i in range(group_count):
            size = avg_size + (1 if i < extra else 0)
            result.append(elements[idx:idx + size])
            idx += size
    return result


def find_spec(p, m, pfirst=True):
    from snakemake_plugin_common.utils import Huawei_All_Specs
    if pfirst:
        index, limiter = 0, p
    else:
        index, limiter = 1, m
    valid_specs = [spec for spec in Huawei_All_Specs if spec[index] >= limiter]
    if pfirst:
        sorted_specs = sorted(valid_specs, key=lambda spec: (spec[0] - p, abs(spec[1] - m)))
    else:
        sorted_specs = sorted(valid_specs, key=lambda spec: (spec[1] - m, abs(spec[0] - p)))
    return sorted_specs[0]
