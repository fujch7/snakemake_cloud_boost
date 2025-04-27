# Author: fujiacheng
# Date: 2025-02-11

from dataclasses import dataclass, field
from typing import Any, Iterable, List, Optional
from snakemake_interface_storage_plugins.settings import StorageProviderSettingsBase
from snakemake_interface_storage_plugins.storage_provider import (
    StorageProviderBase,
    StorageQueryValidationResult,
    ExampleQuery,
    Operation,
)
from snakemake_interface_storage_plugins.storage_object import (
    StorageObjectRead,
    StorageObjectWrite,
    StorageObjectGlob,
    StorageObjectTouch,
    retry_decorator,
)

from snakemake_plugin_common.utils import Configs, decrypto, encrypto, get_all_files

from snakemake_interface_common.exceptions import WorkflowError  # noqa
from snakemake_interface_common.logging import get_logger
from snakemake_interface_storage_plugins.io import IOCacheStorageInterface,Mtime,get_constant_prefix
import obs
import os
from datetime import datetime, timedelta
import time
import re
import asyncio
from urllib.parse import urlparse
from functools import wraps
from concurrent.futures import ThreadPoolExecutor
import shutil


def set_defaults(func):
    @wraps(func)
    def wrapper(self, bucket=None, prefix=None, *args, **kwargs):
        if bucket is None:
            bucket = self.bucket
        if prefix is None:
            prefix = self.key
        return func(self, bucket, prefix, *args, **kwargs)
    return wrapper

@dataclass
class StorageProviderSettings(StorageProviderSettingsBase):
    access_key_id: Optional[str] = field(
        default=None,
        metadata={
            "help": "Huawei Object Storage Access Key ID",
            "env_var": True,
            "required": True,
        },
    )
    secret_access_key: Optional[str] = field(
        default=None,
        metadata={
            "help": "Huawei Object Storage Secret Access Key",
            "env_var": True,
            "required": True,
        },
    )
    endpoint: Optional[str] = field(
        default="https://obs.cn-north-9.myhuaweicloud.com",
        metadata={
            "help": "OBS endpoint URL",
            "required": True,
        },
    )
    region: Optional[str] = field(
        default="cn-north-9",
        metadata={
            "help": "OBS region",
            "required": True,
        },
    )

    username: Optional[str] = field(
        default=None,
        metadata={
            "help": "mgbash username",
            "required": False,
        },
    )

    userId: Optional[str] = field(
        default=None,
        metadata={
            "help": "mgbash userId",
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

class StorageProvider(StorageProviderBase):
    def __post_init__(self):
        
        self.storage_client = obs.ObsClient(access_key_id=decrypto(self.settings.access_key_id), secret_access_key=decrypto(self.settings.secret_access_key), server=self.settings.endpoint)
        if self.settings.username is None:      
            self.mgbashProperties = Configs(os.path.expanduser("~/.mgbash/userConfig.properties")).Defaults
        else:
            self.mgbashProperties = Configs()
            self.mgbashProperties.username = self.settings.username
            self.mgbashProperties.userId = self.settings.userId
            
        if not (hasattr(self.mgbashProperties, "userId") and (self.mgbashProperties.userId != None)):
            self.mgbashProperties.userId = self.getuid(f"obs://magigene-bash/user-data/{self.mgbashProperties.username}(")
            with open(os.path.expanduser("~/.mgbash/userConfig.properties"), "a") as f:
                f.write(f"userId={self.mgbashProperties.userId}\n")
        self.mgbashProperties.dataPath = self.mgbashProperties.dataPath.strip("/")
        # print(self.mgbashProperties.__dict__)

    @retry_decorator
    def getuid(self, query):
        parsed = urlparse(query)
        bucket = parsed.netloc
        key = parsed.path.lstrip("/")
        resp = self.storage_client.listObjects(bucket, prefix=key, delimiter="/", encoding_type='url')
        userid = re.search(r"/\w+\((\d+)\)/$", resp.body.commonPrefixs[0].prefix).group(1)
        return userid

    @classmethod
    def example_queries(cls) -> List[ExampleQuery]:
        return [ExampleQuery(query="obs://mybucket/myfile.txt", description="Example file in obs")]

    def rate_limiter_key(self, query: str, operation: Operation) -> Any:
        return self.settings.endpoint

    def default_max_requests_per_second(self) -> float:
        return 20.0

    def use_rate_limiter(self) -> bool:
        return False

    @classmethod
    def is_valid_query(cls, query: str) -> StorageQueryValidationResult:
        # print(query)
        #if query.startswith("obs://"):
        return StorageQueryValidationResult(query=query, valid=True)
        # return StorageQueryValidationResult(query=query, valid=False, reason="Query must start with obs://")

class StorageObject(
    StorageObjectRead,
    StorageObjectWrite,
    StorageObjectGlob,
    StorageObjectTouch
):
    logger = get_logger()
    def __post_init__(self):
        # print(self.provider.settings.access_key_id)
        # print("Create BOS StorageObject")
        self._raw_path = self.query
        self.storage_client = self.provider.storage_client
        self.mgbashProperties = self.provider.mgbashProperties
        # print(dir(self.workflow))
        # self.retrieve = False # 远程执行不会retrieve
        if not self.query.startswith("obs:/"):
            self.query = f"obs://magigene-bash/user-data/{self.mgbashProperties.username}({self.mgbashProperties.userId})/{self.mgbashProperties.dataPath}/" + self.query
        if not re.search(r"^obs://[^/]", self.query):
            z = re.search(r"^obs:/+(.+)", self.query).group(1)
            self.query = f"obs://{z}"
        parsed = urlparse(self.query)
        self.scheme = parsed.scheme
        self.bucket = parsed.netloc
        self.key = parsed.path.lstrip("/")
        # if "mgbash-public-space" in self.query:
        #     print("#######################################")
        #     print("self.bucket: ", self.bucket)
        #     print("self.key: ", self.key)
        #     print("self.query: ", self.query)
        #     print("#######################################\n")
        if self.key == "":
            raise WorkflowError(f"After bucket name, {self.query} should contain at least one level directory.")
        # print(self.store_object())
    
    @property
    def raw_path(self):
        return self._raw_path

    def set_public(self):
        self.query = f"obs://mgbash-public-space/{self._raw_path}"
        parsed = urlparse(self.query)
        self.scheme = parsed.scheme
        self.bucket = parsed.netloc
        self.key = parsed.path.lstrip("/")

    async def inventory(self, cache: IOCacheStorageInterface):
        pass

    def get_inventory_parent(self) -> Optional[str]:
        return None
        ## Implement logic to return the parent directory of the current object
        ## For BOS, if the object is at the root of the bucket, return None

    def local_suffix(self) -> str:
        if self.bucket == "magigene-bash":
            try:
                suffix = re.search(rf"{self.mgbashProperties.username}\(\d+\)/{self.mgbashProperties.dataPath}/(.+)", self.key).group(1)
            except Exception as e:
                raise WorkflowError(f"Storage path '{self.key}' is not compatilble with mgbash configs: {e}")
        elif self.bucket == "mgbash-public-space":
            suffix = self.key
        else:
            suffix = self.key
        return suffix # .replace("/", "_")

    def cleanup(self):
        # 执行本地清理操作
        pass


    @set_defaults
    def exists(self, bucket=None, prefix=None) -> bool:
        exist_status = None
        resp = self.storage_client.getObjectMetadata(bucket, prefix)
        if resp.status < 300:
        # print(f"{bucket}/{prefix}存在，是文件！")
            exist_status = True
        else:
            if self.is_dir(bucket=bucket, prefix=prefix):
                # print(f"{bucket}/{prefix}存在，是目录！")
                exist_status = True
            else:
                exist_status = False
        return exist_status


    @set_defaults
    def mtime(self, bucket=None, prefix=None) -> float:
        if self.is_dir():
            all_time = [datetime.strptime(item.lastModified, "%Y/%m/%d %H:%M:%S").timestamp() for item in self.list_all_objects(bucket, prefix = f"{prefix}/")]
            return max(all_time)
        else:
            lastmodified = datetime.strptime(self.storage_client.getObjectMetadata(bucket, prefix).body.lastModified, "%a, %d %b %Y %H:%M:%S %Z")
            lastmodified = lastmodified + timedelta(hours=8)
            return lastmodified.timestamp()
            

    @set_defaults
    def list_all_objects(self, bucket=None, prefix=None):
        truncated = True
        mark = None
        while True:
            resp = self.storage_client.listObjects(bucket, prefix=prefix, marker=mark, max_keys=1000, encoding_type='url')
            for content in resp.body.contents: 
                yield content
            if resp.body.is_truncated is True:
                mark = resp.body.next_marker
            else:
                break



    @set_defaults
    def size(self, bucket=None, prefix=None) -> int:
        if self.is_dir():
            s = sum(int(x.size) for x in self.list_all_objects(bucket, prefix = f"{prefix}/"))
        else:
            s = int(self.storage_client.getObjectMetadata(bucket, prefix).body.contentLength)
        return s
   
    @set_defaults
    def is_dir(self, bucket=None, prefix=None):
        resp = self.storage_client.listObjects(bucket, f"{prefix}/")
        if resp.status < 300:
            is_dir = (len(resp.body.contents) > 0 )
        else:
            is_dir = False
        return is_dir

    @set_defaults
    def retrieve_object(self, bucket=None, prefix=None):
        # print(f"retrieve_object: {bucket}   {prefix}")
        # print(f"self.local_path: {self.local_path()}")
        if self.is_dir(bucket=bucket, prefix=prefix):
            if self.local_path().exists():
                self.logger.warning(f"{str(self.local_path())} already exists and will be deleted before retrieving objects.")
                shutil.rmtree(str(self.local_path()))
            all_obj = self.list_all_objects(bucket, prefix = f"{prefix}/")
            with ThreadPoolExecutor(5) as executor:
                futures = []
                for k in all_obj:
                    _ = k.key.removeprefix(f"{prefix}/")
                    local_path = self.local_path() / _
                    local_path.parent.mkdir(parents=True, exist_ok=True)
                    futures.append(executor.submit(self.storage_client.downloadFile, bucket, k.key, str(local_path), 1024 * 1024 * 64, 5, True))
                for future in futures:
                    future.result()
        else:
            self.local_path().parent.mkdir(parents=True, exist_ok=True)
            self.storage_client.downloadFile(bucket, prefix, str(self.local_path()), 1024 * 1024 * 64, 5, True)

    @set_defaults
    def store_object(self, bucket=None, prefix=None): # TODO
        # print("store_object: ", bucket, prefix)
        if self.local_path().is_dir():
            if self.is_dir(bucket=bucket, prefix=prefix):
                self.logger.warning(f"{self.query} is a non-empty directory and will be deleted before storing objects.")
                for x in self.list_all_objects(bucket, prefix = f"{prefix}/"):
                    self.storage_client.deleteObject(bucket, x.key)
            with ThreadPoolExecutor(5) as executor:
                futures = []
                for abs_path, rel_path in get_all_files(str(self.local_path())):
                    futures.append(executor.submit(self.storage_client.uploadFile, bucket, prefix+"/"+rel_path, abs_path, 1024 * 1024 * 64, 5, True))
                for future in futures:
                    future.result()
        else:
            self.storage_client.uploadFile(bucket, prefix, str(self.local_path()), 1024 * 1024 * 64, 5, True)

    async def sources_managed_store(self):
        try:
            async with self._rate_limiter(Operation.STORE):
                if not self.exists():
                    self.store_object()
                else:
                    self.logger.debug(f"Source file {self.query} already exists.")
        except Exception as e:
            raise WorkflowError(f"Failed to store output in storage {self.query}", e)


    @set_defaults
    def remove(self, bucket=None, prefix=None):
        # 目录/文件通用
        if self.is_dir():
            for x in self.list_all_objects(bucket, prefix = f"{prefix}/"):
                self.storage_client.deleteObject(bucket, x.key)
        else:
            self.storage_client.deleteObject(bucket, prefix)
    @retry_decorator
    def list_candidate_matches(self) -> Iterable[str]:
        candidate_prefix = get_constant_prefix(self.key)
        # print("candidate_prefix:", candidate_prefix)
        response = self.list_all_objects(self.bucket, prefix=candidate_prefix)
        # return [f"{self.scheme}://{self.bucket}/{obj.key}" for obj in response]
        a = [re.search(rf"user-data/{self.mgbashProperties.username}\({self.mgbashProperties.userId}\)/{self.mgbashProperties.dataPath}/(.+)", obj.key).group(1) for obj in response]
        # a = [f"{self.scheme}://{self.bucket}/{obj.key}" for obj in response]
        # print(a[0])
        return a


    def touch(self):
        if self.exists(self.bucket, self.key):
            try:
                resp = self.storage_client.copyObject(self.bucket, self.key, self.bucket, self.key)
                if resp >= 300:
                    raise WorkflowError("Copy Object Failed, try it again as a directory.")
            except WorkflowError:
                # 更新一个文件就好
                for x in self.list_all_objects(self.bucket, prefix = f"{self.key}/"):
                    resp = self.storage_client.copyObject(self.bucket, x.key, self.bucket, x.Key)
                    if resp >= 300:
                        raise WorkflowError("Copy Object failed.")
                    break
        else:
            raise WorkflowError(f"{self.query} does not exist.")

