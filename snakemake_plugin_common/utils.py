# Author: fujiacheng
# Date: 2024-08-23

import configparser
from abc import ABC, abstractmethod
import yaml
from os.path import expanduser, exists, isfile
from typing import List, Generator, Optional

import logging
import sys
from subprocess import Popen, PIPE, STDOUT
from collections import deque
from io import StringIO

from snakemake_interface_common.exceptions import WorkflowError

import random
import string
_CHARACTERS = string.ascii_lowercase + string.ascii_uppercase + string.digits
def generate_random_letters(n):
    return ''.join(random.choice(_CHARACTERS) for _ in range(n))

import base64
def encrypto(data: str) -> str:
    return generate_random_letters(3)+base64.b64encode(data.encode()).decode()
def decrypto(encoded_data: str) -> str:
    return base64.b64decode(encoded_data[3:].encode()).decode()


class Subp(Popen):
    logger = None

    @classmethod
    def initialize_logger(cls):
        """
        初始化 logger，只执行一次。
        """
        if (cls.logger is None):
            CMD_LEVEL = 25
            def cmd(self, message, *args, **kwargs):
                if self.isEnabledFor(CMD_LEVEL):
                    self._log(CMD_LEVEL, message, args, **kwargs)
            logging.addLevelName(CMD_LEVEL, "CMD")
            logging.Logger.cmd = cmd
            cls.logger = logging.getLogger("SubpLogger")
            cls.logger.setLevel(logging.INFO)  # 设置日志级别
            console_handler = logging.StreamHandler()
            formatter = logging.Formatter('%(asctime)s - %(levelname)s - %(message)s')
            console_handler.setFormatter(formatter)
            cls.logger.addHandler(console_handler)
            cls.logger.propagate = False      
            cls.logger.debug("Logger initialized.")

    # def __init__(self, *args, **kwargs):
    #     # 初始化 logger
    #     Subp.initialize_logger()

    #     # 默认参数
    #     kwargs.setdefault("shell", True)
    #     kwargs.setdefault("stdout", PIPE)
    #     kwargs.setdefault("stderr", STDOUT)

    #     # 初始化 Popen
    #     super().__init__(*args, **kwargs)

    #     # 记录命令
    #     Subp.logger.cmd(f"{self.args}")

    #     # 获取输出和错误信息
    #     self.stdout, self.stderr = self.communicate()
    #     self.stdout = self.stdout.decode('utf-8').strip("\n") if self.stdout else ""
    #     self.stderr = self.stderr.decode('utf-8').strip("\n") if self.stderr else ""

    #     dq_stdout = deque(self.stdout.splitlines())
    #     dq_stderr = deque()

    #     # 错误处理
    #     if self.returncode != 0:
    #         while True:
    #             try:
    #                 a = dq_stdout.pop()
    #             except IndexError:
    #                 break
    #             dq_stderr.appendleft(a)
    #             if a.startswith("+ "):
    #                 break
    #         self.print_log(dq_stdout, dq_stderr)
    #         raise RuntimeError(f"Command exited with non-zero status {self.returncode}.")
    #     else:
    #         self.print_log(dq_stdout, dq_stderr)

    # 
    # def print_log(self, dq_stdout, dq_stderr):
    #     for l in dq_stdout:
    #         if l.startswith("+ "):
    #             Subp.logger.cmd(l[2:])
    #         else:
    #             Subp.logger.info(l)
    #     for l in dq_stderr:
    #         if l.startswith("+ "):
    #             Subp.logger.cmd(l[2:])
    #         else:
    #             Subp.logger.error(l)
                
            
            

    def __init__(self, *args, **kwargs):
        # 初始化 logger
        Subp.initialize_logger()

        # 默认参数
        kwargs.setdefault("shell", True)
        kwargs.setdefault("stdout", PIPE)
        kwargs.setdefault("stderr", PIPE)

        # 初始化 Popen
        super().__init__(*args, **kwargs)

        # 记录命令
        Subp.logger.cmd(f"{self.args}")

        # 获取输出和错误信息
        self.stdout, self.stderr = self.communicate()
        self.stdout = self.stdout.decode('utf-8').strip("\n") if self.stdout else ""
        self.stderr = self.stderr.decode('utf-8').strip("\n") if self.stderr else ""

        # 记录输出
        if self.stdout:
            Subp.logger.info(self.stdout)

        # 错误处理
        if self.returncode != 0:
            error_msg = f"Command exited with non-zero status {self.returncode}."
            if self.stderr:
                Subp.logger.error(self.stderr)
            Subp.logger.error(error_msg)
            raise WorkflowError(error_msg)

        # 打印未报错的 stderr
        if self.stderr:
            Subp.logger.info(self.stderr)

class Configs(dict):
    def __init__(self, obj=None):
        super().__init__()
        if obj is None:
            return

        if isinstance(obj, str):
            if exists(obj):
                obj = self._read(obj)
            else:
                obj = {}

        if isinstance(obj, dict):
            self._convert(obj)

    def update(self, obj: dict):
        self._convert(obj)

    def _read(self, filename):
        config = configparser.ConfigParser()
        config.optionxform = str
        result = {}

        if filename.endswith(("yaml", "yml")):
            try:
                with open(filename, "r") as file:
                    return yaml.safe_load(file) or {}
            except yaml.YAMLError:
                print(f"YAML parse failed, retrying as INI...")

        try:
            config.read(filename)
            if not config.sections():
                raise configparser.MissingSectionHeaderError(
                    filename, 1, 'No section header found'
                )
            for section in config.sections():
                result[section] = dict(config.items(section))
            return result
        except configparser.MissingSectionHeaderError:
            with open(filename, "r") as file:
                file_content = "[Defaults]\n" + file.read()
            config.read_string(file_content)
            for section in config.sections():
                result[section] = dict(config.items(section))
            return result

    def _convert(self, dictionary):
        for key, value in dictionary.items():
            if isinstance(value, dict):
                value = Configs(value)
            super().__setitem__(key, value)
            if not hasattr(self.__class__, key):
                super().__setattr__(key, value)

    def __setitem__(self, key, value):
        if isinstance(value, dict) and not isinstance(value, Configs):
            value = Configs(value)
        super().__setitem__(key, value)
        if not hasattr(self.__class__, key):
            super().__setattr__(key, value)

    def __setattr__(self, key, value):
        if key in self.__dict__ or hasattr(self.__class__, key):
            super().__setattr__(key, value)
        else:
            self[key] = value

    def __getitem__(self, key):
        return super().__getitem__(key)

    def __repr__(self):
        return f"Configs({dict(self)})"

class StorageClient(ABC):
    
    @abstractmethod
    def __init__(self, query):
        ...

class ExecutorClient(ABC):
    
    @abstractmethod
    def __init__(self, query):
        ...


def storage_object_instance(query, is_public = False):

    from snakemake.settings.types import StorageSettings
    # from snakemake_storage_plugin_volcanotos import StorageObject
    from snakemake_interface_storage_plugins.registry import StoragePluginRegistry
    from snakemake.cli import parse_args
    from pathlib import Path

    _, args = parse_args(None)
    storage_settings = StorageSettings(
        default_storage_provider=args.default_storage_provider,
        default_storage_prefix=args.default_storage_prefix,
        local_storage_prefix=args.local_storage_prefix,
        remote_job_local_storage_prefix=args.remote_job_local_storage_prefix,
        shared_fs_usage=args.shared_fs_usage,
        keep_storage_local=args.keep_storage_local_copies,
        notemp=args.notemp,
        all_temp=args.all_temp,
        unneeded_temp_files=args.unneeded_temp_files,
    )

    storage_provider_settings = {
        name: StoragePluginRegistry().get_plugin(name).get_settings(args)
        for name in StoragePluginRegistry().get_registered_plugins()
    }

    plugin = StoragePluginRegistry().get_plugin(
        storage_settings.default_storage_provider
    )

    plugin_settings = storage_provider_settings.get(
        storage_settings.default_storage_provider
    ).get_settings(None)
    plugin.validate_settings(plugin_settings)

    provider_instance = plugin.storage_provider(
        local_prefix=storage_settings.local_storage_prefix,
        settings=plugin_settings,
        is_default=True,
    )
    query_validity = provider_instance.is_valid_query(query)
    if not query_validity:
        raise ApiError(
            f"Error when applying default storage provider "
            f"{storage_settings.default_storage_provider} to upload workflow "
            f"sources. {query_validity}"
        )
    storage_file = provider_instance.object(query)

    if is_public:
        if storage_file.bucket != "mgbash-public-space":
            storage_file.set_public()

    if args.default_storage_provider:
        if storage_file.bucket != "mgbash-public-space":
            suffix = query
        else:
            suffix = storage_file.key
        localpath = Path(f"{args.local_storage_prefix}/{args.default_storage_provider}/{suffix}")
        storage_file.set_local_path(localpath)

    return storage_file


import argparse

def parse_docker_options(option_str):
    parser = argparse.ArgumentParser(description="Parse Docker run options")

    parser.add_argument('--rm', action='store_true', help='Automatically remove the container when it exits')
    parser.add_argument('--log-opt', action='append', help='Set log driver options')
    parser.add_argument('-v', '--volume', action='append', help='Bind mount a volume')
    parser.add_argument('-e', '--env', action='append', help='Set environment variables')
    parser.add_argument('-w', '--workdir', action='append', help='Set container workdir.')
    parser.add_argument('-u', '--user', action='append', help='Set username or uid.')
    # Split the option string into a list of arguments
    args = option_str.split()

    # Parse the arguments
    parsed_args = parser.parse_args(args)

    # Convert parsed_args to a dictionary
    return vars(parsed_args)

def restore_docker_options(parsed_options):
    options_list = []

    if parsed_options.get('rm'):
        options_list.append('--rm')

    if parsed_options.get('log_opt'):
        for log_opt in parsed_options['log_opt']:
            options_list.append('--log-opt')
            options_list.append(log_opt)

    if parsed_options.get('volume'):
        for volume in parsed_options['volume']:
            options_list.append('-v')
            options_list.append(volume)

    if parsed_options.get('env'):
        for env in parsed_options['env']:
            options_list.append('-e')
            options_list.append(env)

    if parsed_options.get('workdir'):
        for workdir in parsed_options['workdir']:
            options_list.append('-w')
            options_list.append(workdir)

    if parsed_options.get('user'):
        for user in parsed_options['user']:
            options_list.append('-u')
            options_list.append(user)

    return ' '.join(options_list)

def docker_run_options(option_strs_list:List[str]):
    merged_options = {
        'rm': False,
        'log_opt': [],
        'volume': [],
        'env': [],
        'workdir': [],
        'user': []
    }

    for option_str in option_strs_list:
        parsed_options = parse_docker_options(option_str)

        if parsed_options.get('rm'):
            merged_options['rm'] = True

        if parsed_options.get('log_opt'):
            merged_options['log_opt'] = list(set(merged_options['log_opt'] + parsed_options['log_opt']))

        if parsed_options.get('volume'):
            merged_options['volume'] = list(set(merged_options['volume'] + parsed_options['volume']))

        if parsed_options.get('env'):
            merged_options['env'] = list(set(merged_options['env'] + parsed_options['env']))
        
        if parsed_options.get('workdir'):
            merged_options['workdir'] = list(set(merged_options['workdir'] + parsed_options['workdir']))

        if parsed_options.get('user'):
            merged_options['user'] = list(set(merged_options['user'] + parsed_options['user']))

    return restore_docker_options(merged_options)

def get_all_files(path: str):
    """
    获取目录中所有文件的绝对路径和相对于给定路径的相对路径。

    :param path: 要搜索的目录路径
    :return: 包含文件绝对路径和相对路径的元组列表
    """
    import os

    if not os.path.exists(path):
        raise ValueError(f"Path does not exist: {path}")
    if not os.path.isdir(path):
        raise ValueError(f"Path is not a directory: {path}")
    
    for root, dirs, files in os.walk(path):
        for f in files:
            abs_path = os.path.abspath(os.path.join(root, f))  # 绝对路径
            rel_path = os.path.relpath(abs_path, path)  # 相对路径
            yield (abs_path, rel_path)


def send_email(recipient, subject, body):
    import smtplib
    from email.mime.text import MIMEText
    from email.header import Header
    sender = "magigenepipeline@163.com"
    password = "VDQeuTktkKDnjGvc"
    smtp_server = "smtp.163.com"
    smtp_port = 465
    message = MIMEText(body, "plain", "utf-8")
    message["From"] = Header(sender, "utf-8")
    message["To"] = Header(recipient, "utf-8")
    message["Subject"] = Header(subject, "utf-8")
    # 连接到 SMTP 服务器
    with smtplib.SMTP_SSL(smtp_server, smtp_port) as server:
        server.login(sender, password)
        server.sendmail(sender, recipient, message.as_string())

All_Specs = [(128,256), (128,512),(16,128), (16,32), 
             (16,64),(2,16), (2,2), (2,4), (2,8), 
             (32,128), (32,256), (32,64), (4,16), 
             (4,32), (4,4),(4,8),(64,128), (64,256),
             (64,512), (8,16), (8,32), (8,64), (8,8)]

Huawei_All_Specs = [(1,1), (1,2), (128,256), (128,512), (1,4),(16,128), (16,32),
                    (16,64), (2,16), (2,4),(2,8), (32,128), (32,256),(32,64), (4,16), (4,32), (4,8),
                    (64,128),(64,256), (64,512), (8,16), (8,32), (8,64)]
