__author__ = "Jiacheng Fu"
__copyright__ = "Copyright 2024, Jiacheng Fu"
__email__ = "fujch7@mail2.sysu.edu.cn"
__license__ = "MIT"

import subprocess
import os
import re
import inspect

from snakemake.exceptions import WorkflowError
from snakemake.logging import logger
from snakemake_plugin_common.utils import docker_run_options

def shellcmd(cmd, resources:dict):
    """Execute shell command inside docker container given optional args
    and environment variables to be passed."""

    database = resources.get("database", None)
    if database != None:
        database = True
    disk_gb = resources.get("disk_gb", 0)
    docker_image = resources.get("docker_image", None)
    docker_run_args = resources.get("docker_run_args", "")
    docker_run_env = resources.get("docker_run_env", "")
    docker_run_volumn = resources.get("docker_run_volumn", "")
    docker_run_logopt = resources.get("docker_run_logopt", "")
    command_prefix = resources.get("command_prefix", "")
    command_suffix = resources.get("command_suffix", "")
    # job run in local or not
    frame = inspect.currentframe()
    _locals = frame.f_back.f_back.f_back.f_locals
    _job_rule = _locals["job_rule"]
    _workflow = _locals["job_rule"].workflow
    this_shell_is_local = _workflow.is_local(_job_rule)

    if not this_shell_is_local:
        if disk_gb:
            df = subprocess.Popen("df", shell=True, stdout = subprocess.PIPE, stderr = subprocess.PIPE)
            df.stdout, df.stderr = df.communicate()
            df.stdout = df.stdout.decode('utf-8').strip("\n")
            df.stderr = df.stderr.decode('utf-8').strip("\n")
            mp2dev = {}
            for std in df.stdout.split("\n")[1:]:
                dev, mp = std.split()[0], std.split()[-1]
                if re.search(r"/dev/.*d[b-z]", dev) and mp != "/database":
                    mp2dev[mp] = dev
            if len(mp2dev) != 1:
                raise WorkflowError("Data disk is ambiguous.")
            mp = list(mp2dev)[0].rstrip("/")
        else:
            mp = os.getcwd()
    else:
        mp = os.getcwd()

 
    disk_gb_mount = f"-v {mp}:{mp}"

    if docker_run_args:
        _docker_run_args = docker_run_args + " " + disk_gb_mount + f" -w {os.getcwd()}"
        
    else:
        opt_list = [docker_run_env, docker_run_volumn, docker_run_logopt]
        # 不论是否有挂载的数据盘，这个盘都已经提前挂载到$(pwd)/{self.prefix1}了
        opt_list.append(disk_gb_mount)
        if database:
            opt_list.append("-v /database:/database")
        opt_list.append(f"--rm --log-opt max-size=10m --log-opt max-file=3 -v /mnt/sfs_turbo:/mnt/sfs_turbo -w {os.getcwd()}")
        _docker_run_args = docker_run_options(opt_list)


    _docker_run_args = _docker_run_args + f" -u {os.getuid()}"

    cmd = "docker run {} {} bash -c '{}'".format(
                    _docker_run_args,
                    docker_image,
                    cmd.replace("'", r"'\''"),
    )
    if command_prefix:
        cmd = command_prefix + " && " + cmd
    if command_suffix:
        cmd = cmd + " && " + command_suffix
    logger.debug(cmd)
    return cmd
