"""
Test class level functionality.
"""

import pickle
import time
from multiprocessing.pool import ThreadPool
from typing import Dict, Union

import fsspec.core
import pytest

from ossfs import AioOSSFileSystem, OSSFileSystem
from ossfs.base import BaseOSSFileSystem
from tests.conftest import function_name


@pytest.mark.parametrize("aio", [False, True])
@pytest.mark.parametrize("default_cache_type", ["none", "bytes", "readahead"])
def test_default_cache_type(
    init_config: Dict, default_cache_type: str, test_path: str, aio: bool
):
    path = f"{test_path}/{function_name()}/"
    data = b"a" * (10 * 2**20)
    file = path + "/test_default_cache_type/file"
    init_config["default_cache_type"] = default_cache_type
    if aio:  # noqa: SIM108
        ossfs = AioOSSFileSystem(**init_config)
    else:
        ossfs = OSSFileSystem(**init_config)
    with ossfs.open(file, "wb") as f_wb:
        f_wb.write(data)

    with ossfs.open(file, "rb") as f_rb:
        assert isinstance(f_rb.cache, fsspec.core.caches[default_cache_type])
        out = f_rb.read(len(data))
        assert len(data) == len(out)
        assert out == data


@pytest.mark.parametrize("ossfs", ["sync", "async"], indirect=True)
@pytest.mark.parametrize("cache_type", ["none", "bytes", "readahead"])
def test_cache_type(
    ossfs: Union["OSSFileSystem", "AioOSSFileSystem"], cache_type: str, test_path: str
):
    path = f"{test_path}/{function_name(ossfs)}/"
    data = b"a" * (10 * 2**20)
    file = path + "/test_cache_type/file"

    with ossfs.open(file, "wb") as f_wb:
        f_wb.write(data)

    with ossfs.open(file, "rb", cache_type=cache_type) as f_rb:
        assert isinstance(f_rb.cache, fsspec.core.caches[cache_type])
        out = f_rb.read(len(data))
        assert len(data) == len(out)
        assert out == data


@pytest.mark.parametrize("ossfs", ["sync", "async"], indirect=True)
def test_current(ossfs: Union["OSSFileSystem", "AioOSSFileSystem"], init_config: Dict):
    ossfs._cache.clear()
    ossfs = OSSFileSystem(**init_config)
    assert ossfs.current() is ossfs
    assert OSSFileSystem.current() is ossfs


def test_connect_many(init_config: Dict, test_bucket_name: str):
    def task(num):
        ossfs = OSSFileSystem(**init_config)
        ossfs.ls(test_bucket_name)
        time.sleep(5)
        ossfs.ls(test_bucket_name)
        return True

    pool = ThreadPool(processes=20)
    out = pool.map(task, range(40))
    assert all(out)
    pool.close()
    pool.join()


@pytest.mark.parametrize("ossfs", ["sync", "async"], indirect=True)
def test_pickle(ossfs: Union["OSSFileSystem", "AioOSSFileSystem"], test_path: str):
    path = f"{test_path}/{function_name(ossfs)}/"
    for number in range(10):
        ossfs.touch(path + "file" + str(number))

    ossfs1 = pickle.loads(pickle.dumps(ossfs))
    assert ossfs.ls(path) == ossfs1.ls(path)
    ossfs2 = pickle.loads(pickle.dumps(ossfs1))
    assert ossfs.ls(path) == ossfs2.ls(path)


def test_strip_protocol():
    """
    Test protocols
    """
    address = "http://oss-cn-hangzhou.aliyuncs.com/mybucket/myobject"
    assert BaseOSSFileSystem._strip_protocol(address) == "/mybucket/myobject"
    address = "oss://mybucket/myobject"
    assert BaseOSSFileSystem._strip_protocol(address) == "/mybucket/myobject"


@pytest.mark.parametrize(
    "cache_kwargs",
    [
        {"use_listings_cache": False},
        {"listings_expiry_time": 0},
    ],
)
def test_ls_without_dircache_sync(mocker, cache_kwargs: Dict):
    entries = [{"name": "bucket/dir/file.txt", "type": "file", "size": 3}]
    bucket_obj = mocker.Mock(creation_date=0)
    bucket_obj.name = "bucket"

    fs = OSSFileSystem(
        endpoint="http://oss-cn-hangzhou.aliyuncs.com",
        key="k",
        secret="s",
        skip_instance_cache=True,
        **cache_kwargs,
    )
    mocker.patch.object(fs, "_get_object_info_list", return_value=entries)
    mocker.patch.object(fs, "_call_oss", return_value=[bucket_obj])

    if "listings_expiry_time" in cache_kwargs:
        clock = iter(float(i) for i in range(1, 100))
        mocker.patch("fsspec.dircache.time.time", side_effect=lambda: next(clock))
        fs.dircache["bucket/dir"] = entries
        fs.dircache[""] = [
            {"name": "bucket", "type": "directory", "size": 0, "CreateTime": 0}
        ]

    assert fs.ls("bucket/", detail=False) == ["bucket/dir/file.txt"]
    assert fs.ls("bucket/dir/", detail=False) == ["bucket/dir/file.txt"]
    assert fs.find("bucket/", prefix="dir") == ["bucket/dir/file.txt"]
    assert fs.ls("/", detail=False) == ["/bucket"]


@pytest.mark.parametrize(
    "cache_kwargs",
    [
        {"use_listings_cache": False},
        {"listings_expiry_time": 0},
    ],
)
def test_ls_and_isdir_without_dircache_async(mocker, cache_kwargs: Dict):
    entries = [{"name": "bucket/dir/file.txt", "type": "file", "size": 3}]

    async def fake_iterdir(*args, **kwargs):
        for entry in entries:
            yield entry

    bucket_obj = mocker.Mock()
    bucket_obj.name = "bucket"
    list_buckets_result = mocker.Mock(buckets=[bucket_obj])

    fs = AioOSSFileSystem(
        endpoint="http://oss-cn-hangzhou.aliyuncs.com",
        key="k",
        secret="s",
        skip_instance_cache=True,
        **cache_kwargs,
    )
    mocker.patch.object(fs, "_iterdir", side_effect=fake_iterdir)
    mocker.patch.object(
        fs, "_call_oss", new_callable=mocker.AsyncMock, return_value=list_buckets_result
    )

    if "listings_expiry_time" in cache_kwargs:
        clock = iter(float(i) for i in range(1, 100))
        mocker.patch("fsspec.dircache.time.time", side_effect=lambda: next(clock))
        fs.dircache["bucket/dir"] = entries
        fs.dircache[""] = [{"name": "bucket", "type": "directory", "size": 0}]

    assert fs.ls("bucket/dir/", detail=False) == ["bucket/dir/file.txt"]
    assert fs.ls("bucket/dir/", detail=False, refresh=True) == ["bucket/dir/file.txt"]
    assert fs.ls("/", detail=False) == ["/bucket"]
    assert fs.ls("/", detail=False, refresh=True) == ["/bucket"]
    assert fs.isdir("bucket/dir") is True


def test_dircache_expiry_race_and_cache_hits_sync(mocker):
    entries = [{"name": "bucket/file.txt", "type": "file", "size": 3}]
    cached_buckets = [
        {"name": "bucket", "type": "directory", "size": 0, "CreateTime": 0}
    ]
    fs = OSSFileSystem(
        endpoint="http://oss-cn-hangzhou.aliyuncs.com",
        key="k",
        secret="s",
        skip_instance_cache=True,
        listings_expiry_time=10,
    )
    get_list_mock = mocker.patch.object(
        fs, "_get_object_info_list", side_effect=AssertionError("unexpected OSS call")
    )
    call_oss_mock = mocker.patch.object(
        fs, "_call_oss", side_effect=AssertionError("unexpected OSS call")
    )

    # First tick seeds entry (100.0); second tick hits cache (105.0); third tick
    # expires (120.0), triggering KeyError if __contains__ and __getitem__ both run.
    clock = iter([100.0, 105.0, 120.0])
    mocker.patch("fsspec.dircache.time.time", side_effect=lambda: next(clock))
    fs.dircache["bucket"] = entries
    assert fs.ls("bucket/", detail=False) == ["bucket/file.txt"]

    clock = iter([100.0, 105.0, 120.0])
    mocker.patch("fsspec.dircache.time.time", side_effect=lambda: next(clock))
    fs.dircache[""] = cached_buckets
    assert fs.ls("/", detail=False) == ["/bucket"]

    clock = iter([100.0, 105.0, 120.0])
    mocker.patch("fsspec.dircache.time.time", side_effect=lambda: next(clock))
    fs.dircache["empty"] = []
    assert fs.ls("empty/", detail=False) == []

    get_list_mock.assert_not_called()
    call_oss_mock.assert_not_called()


def test_dircache_expiry_race_and_cache_hits_async(mocker):
    dir_entries = [{"name": "bucket/dir/file.txt", "type": "file", "size": 3}]
    parent_entries = [
        {"name": "bucket/sub", "type": "directory", "size": 0},
        {"name": "bucket/file.txt", "type": "file", "size": 3},
    ]
    fs = AioOSSFileSystem(
        endpoint="http://oss-cn-hangzhou.aliyuncs.com",
        key="k",
        secret="s",
        skip_instance_cache=True,
        listings_expiry_time=10,
    )
    iterdir_mock = mocker.patch.object(
        fs, "_iterdir", side_effect=AssertionError("unexpected OSS call")
    )
    call_oss_mock = mocker.patch.object(
        fs, "_call_oss", side_effect=AssertionError("unexpected OSS call")
    )

    # _ls_dir cache hit and expiry-between-check-and-read guard
    clock = iter([100.0, 105.0, 120.0])
    mocker.patch("fsspec.dircache.time.time", side_effect=lambda: next(clock))
    fs.dircache["bucket/dir"] = dir_entries
    assert fs.ls("bucket/dir/", detail=False) == ["bucket/dir/file.txt"]

    # _ls_dir empty cached listing
    clock = iter([100.0, 105.0, 120.0])
    mocker.patch("fsspec.dircache.time.time", side_effect=lambda: next(clock))
    fs.dircache["empty"] = []
    assert fs.ls("empty/", detail=False) == []

    # _ls_buckets cache hit and expiry-between-check-and-read guard
    clock = iter([100.0, 105.0, 120.0])
    mocker.patch("fsspec.dircache.time.time", side_effect=lambda: next(clock))
    fs.dircache[""] = [{"name": "bucket", "type": "directory", "size": 0}]
    assert fs.ls("/", detail=False) == ["/bucket"]

    # _isdir / _cache_result_analysis with cached norm_path (True and False)
    clock = iter([100.0, 105.0, 120.0])
    mocker.patch("fsspec.dircache.time.time", side_effect=lambda: next(clock))
    fs.dircache["bucket/dir"] = dir_entries
    assert fs.isdir("bucket/dir") is True

    clock = iter([100.0, 105.0, 120.0])
    mocker.patch("fsspec.dircache.time.time", side_effect=lambda: next(clock))
    fs.dircache["bucket/self"] = [{"name": "bucket/self", "type": "file", "size": 1}]
    assert fs.isdir("bucket/self") is False

    # _isdir / _cache_result_analysis with cached parent (dir, file, and missing)
    clock = iter([100.0] + [105.0] * 10)
    mocker.patch("fsspec.dircache.time.time", side_effect=lambda: next(clock))
    fs.dircache["bucket"] = parent_entries
    assert fs.isdir("bucket/sub") is True
    assert fs.isdir("bucket/file.txt") is False
    assert fs.isdir("bucket/missing") is False

    # Parent expiry between __contains__ and __getitem__ in _isdir
    clock = iter([100.0, 105.0, 105.0, 120.0, 120.0])
    mocker.patch("fsspec.dircache.time.time", side_effect=lambda: next(clock))
    fs.dircache["bucket2"] = [{"name": "bucket2/sub", "type": "directory", "size": 0}]
    assert fs.isdir("bucket2/sub") is True

    # Neither path nor parent cached returns None from _cache_result_analysis
    clock = iter([105.0, 105.0])
    mocker.patch("fsspec.dircache.time.time", side_effect=lambda: next(clock))
    assert fs._cache_result_analysis("bucket/uncached", "bucket_uncached") is None

    iterdir_mock.assert_not_called()
    call_oss_mock.assert_not_called()
