#
# Copyright (c) 2012-2025 Snowflake Computing Inc. All rights reserved.
#

import os
import random
import shutil
import string

import pytest

from snowflake.snowpark._internal.utils import is_in_stored_procedure, TempObjectType
from snowflake.snowpark.exceptions import (
    SnowparkClientException,
    SnowparkSQLException,
    SnowparkUploadFileException,
)
from tests.utils import IS_IN_STORED_PROC, IS_WINDOWS, Utils, multithreaded_run


def random_alphanumeric_name():
    return "".join(
        random.choice(string.ascii_uppercase + string.ascii_lowercase + string.digits)
        for _ in range(5)
    )


@pytest.fixture(scope="module")
def temp_source_directory(tmpdir_factory):
    directory = tmpdir_factory.mktemp("snowpark_test_source")
    yield directory
    if not is_in_stored_procedure():
        shutil.rmtree(str(directory))


@pytest.fixture(scope="module")
def temp_target_directory(tmpdir_factory):
    directory = tmpdir_factory.mktemp("snowpark_test_target")
    yield directory
    if not is_in_stored_procedure():
        shutil.rmtree(str(directory))


@pytest.fixture(scope="module")
def path1(temp_source_directory):
    file = temp_source_directory.join(f"file_1_{Utils.random_alphanumeric_str(10)}.csv")
    file.write_text("abc, 123,\n", encoding="UTF-8")
    yield str(file)


@pytest.fixture(scope="module")
def path2(temp_source_directory):
    file = temp_source_directory.join(f"file_2_{Utils.random_alphanumeric_str(10)}.csv")
    file.write_text("abc, 123,\n", encoding="UTF-8")
    yield str(file)


@pytest.fixture(scope="module")
def path3(temp_source_directory):
    file = temp_source_directory.join(f"file_3_{Utils.random_alphanumeric_str(10)}.csv")
    file.write_text("abc, 123,\n", encoding="UTF-8")
    yield str(file)


@pytest.fixture(scope="module")
def path4(temp_source_directory):
    import gzip

    file = temp_source_directory.join(
        f"file_4_{Utils.random_alphanumeric_str(10)}.csv.gz"
    )
    filename = str(file)
    with gzip.open(filename, "wb") as f:
        f.write(b"abc, 123,\n")
    yield filename


@multithreaded_run()
def test_put_with_one_file(
    session, temp_stage, path1, path2, path3, local_testing_mode
):
    stage_prefix = f"prefix_{random_alphanumeric_name()}"
    stage_with_prefix = f"@{temp_stage}/{stage_prefix}/"
    first_result = session.file.put(
        f"file://{path1}", stage_with_prefix, auto_compress=not local_testing_mode
    )[0]
    first_result_with_statement_params = session.file.put(
        f"file://{path1}",
        stage_with_prefix,
        statement_params={"SF_PARTNER": "FAKE_PARTNER"},
        auto_compress=not local_testing_mode,
    )[0]
    file_name_1 = os.path.basename(path1)
    assert (
        first_result.source == first_result_with_statement_params.source == file_name_1
    )
    assert (
        first_result.target
        == first_result_with_statement_params.target
        == f"{file_name_1}.gz"
        if not local_testing_mode
        else file_name_1
    )
    assert first_result.source_size in (
        10,
        11,
    ) and first_result_with_statement_params.source_size in (10, 11)
    # in local testing, target size on mac and linux is 10, on windows is 11.
    # 64/96 are legacy gzip (FNAME left in the header); 32 is V5 (no FNAME).
    target_size_set = (32, 64, 96) if not local_testing_mode else (10, 11)
    with_statement_params_target_size_set = (
        (0, 32, 64) if not local_testing_mode else (10, 11)
    )
    assert (
        first_result.target_size in target_size_set
        and first_result_with_statement_params.target_size
        in with_statement_params_target_size_set
    )
    assert (
        first_result.source_compression
        == first_result_with_statement_params.source_compression
        == "NONE"
    )
    assert (
        first_result.target_compression
        == first_result_with_statement_params.target_compression
        == "GZIP"
        if not local_testing_mode
        else "NONE"
    )
    assert (
        first_result.status == "UPLOADED"
        and first_result_with_statement_params.status in ("SKIPPED", "UPLOADED")
    )
    assert first_result.message == first_result_with_statement_params.message == ""
    # Scala has encryption but python doesn't
    # assert first_result.encryption == "DECRYPTED"

    second_result = session.file.put(
        f"file://{path2}", stage_with_prefix, auto_compress=False
    )[0]
    file_name_2 = os.path.basename(path2)
    assert second_result.source == file_name_2
    assert second_result.target == file_name_2
    assert second_result.source_size in (10, 11)
    assert second_result.target_size in (16, 17) if not local_testing_mode else (10,)
    assert second_result.source_compression == "NONE"
    assert second_result.target_compression == "NONE"
    assert second_result.status == "UPLOADED"
    assert second_result.message == ""

    # PUT another file: without "file://" and "@" for localFileName and stageLocation
    # put() will add "file://" for localFileName, add "@" for stageLocation
    third_result = session.file.put(
        path3, f"{temp_stage}/{stage_prefix}/", auto_compress=not local_testing_mode
    )[0]
    file_name_3 = os.path.basename(path3)
    assert third_result.source == file_name_3
    assert (
        third_result.target == f"{file_name_3}.gz"
        if not local_testing_mode
        else file_name_3
    )
    assert third_result.source_size in (10, 11)
    assert third_result.target_size in (32, 64, 96) if not local_testing_mode else (10,)
    assert third_result.source_compression == "NONE"
    assert (
        third_result.target_compression == "GZIP" if not local_testing_mode else "NONE"
    )
    assert third_result.status == "UPLOADED"
    assert third_result.message == ""


def test_put_with_one_file_twice(session, temp_stage, path1, local_testing_mode):
    stage_prefix = f"prefix_{random_alphanumeric_name()}"
    stage_with_prefix = f"@{temp_stage}/{stage_prefix}/"
    session.file.put(
        f"file://{path1}", stage_with_prefix, auto_compress=not local_testing_mode
    )

    # put the same file again
    second_result = session.file.put(
        f"file://{path1}",
        stage_with_prefix,
        overwrite=False,
        auto_compress=not local_testing_mode,
    )[0]
    file_name = os.path.basename(path1)
    assert second_result.source == file_name
    assert (
        second_result.target == f"{file_name}.gz"
        if not local_testing_mode
        else file_name
    )
    assert second_result.source_size in (10, 11)
    # On GCP, the files are not skipped if target file already exists
    assert (
        second_result.target_size in (0, 32, 64, 96)
        if not local_testing_mode
        else (10,)
    )
    assert second_result.source_compression == "NONE"
    assert (
        second_result.target_compression == "GZIP" if not local_testing_mode else "NONE"
    )
    assert second_result.status in ("SKIPPED", "UPLOADED")
    # Scala has "message" field. Python has an empty "message"
    # assert "File with same destination name and checksum already exists" in second_result.message


def test_put_overwrite(session, temp_stage, tmp_path):
    file = tmp_path / f"{random_alphanumeric_name()}.csv"
    stage = f"@{temp_stage}/prefix_{random_alphanumeric_name()}"

    for content in (b"first", b"second"):
        file.write_bytes(content)
        result = session.file.put(
            str(file), stage, overwrite=True, auto_compress=False
        )[0]
        assert result.status == "UPLOADED"
        with session.file.get_stream(f"{stage}/{file.name}") as stream:
            assert stream.read() == content


@pytest.mark.skipif(
    IS_IN_STORED_PROC, reason="cannot write file to root directory in sandbox"
)
def test_put_with_one_relative_path_file(
    session, temp_stage, path1, local_testing_mode
):
    stage_prefix = f"prefix_{random_alphanumeric_name()}"
    stage_with_prefix = f"@{temp_stage}/{stage_prefix}/"
    file_name = os.path.basename(path1)
    shutil.copyfile(path1, file_name)
    try:
        first_result = session.file.put(
            f"file://{file_name}",
            stage_with_prefix,
            auto_compress=not local_testing_mode,
        )[0]
        assert first_result.source == file_name
        assert (
            first_result.target == f"{file_name}.gz"
            if not local_testing_mode
            else file_name
        )
        assert first_result.source_size in (10, 11)
        assert (
            first_result.target_size in (32, 64, 96)
            if not local_testing_mode
            else (10,)
        )
        assert first_result.source_compression == "NONE"
        assert (
            first_result.target_compression == "GZIP"
            if not local_testing_mode
            else "NONE"
        )
        assert first_result.status == "UPLOADED"
        assert first_result.message == ""
    finally:
        os.remove(file_name)


def test_put_with_multiple_files(
    session, temp_stage, temp_source_directory, path1, path2, path3, local_testing_mode
):
    stage_prefix = f"prefix_{random_alphanumeric_name()}"
    stage_with_prefix = f"@{temp_stage}/{stage_prefix}/"
    first_result = session.file.put(
        f"file://{temp_source_directory}/*",
        stage_with_prefix,
        auto_compress=not local_testing_mode,
    )
    assert len(first_result) == 3
    assert all(row.status == "UPLOADED" for row in first_result)

    # Upload again.
    second_result = session.file.put(
        f"file://{temp_source_directory}/*",
        stage_with_prefix,
        auto_compress=not local_testing_mode,
    )
    assert len(second_result) == 3
    # On GCP, the files are not skipped if target file already exists
    assert all(row.status in ("UPLOADED", "SKIPPED") for row in second_result)


def test_put_negative(
    session, temp_stage, temp_source_directory, path1, local_testing_mode
):
    stage_prefix = f"prefix_{random_alphanumeric_name()}"
    stage_with_prefix = f"@{temp_stage}/{stage_prefix}/"

    # legacy: "File doesn't exist"; V5: "File does not exist"
    with pytest.raises(SnowparkSQLException, match=r"File does(?:n't| not) exist"):
        session.file.put(
            f"file://{temp_source_directory}/not_exists_file.txt",
            stage_with_prefix,
            auto_compress=not local_testing_mode,
        )

    if not local_testing_mode:
        # local testing currently doesn't support stage CRUD
        with pytest.raises(SnowparkSQLException) as stage_not_exist_info:
            session.file.put(f"file://{path1}", "@NOT_EXIST_STAGE_NAME_TEST")
        assert "does not exist or not authorized." in str(stage_not_exist_info.value)


def test_put_stream_with_one_file(
    session, temp_stage, path1, path2, path3, path4, local_testing_mode
):
    stage_prefix = f"prefix_{random_alphanumeric_name()}"
    stage_with_prefix = f"@{temp_stage}/{stage_prefix}"
    file_name = os.path.basename(path1)
    with open(path1, "rb") as fd:
        first_result = session.file.put_stream(
            fd, f"{stage_with_prefix}/{file_name}", auto_compress=not local_testing_mode
        )
    assert first_result.source == file_name
    assert (
        first_result.target == file_name + ".gz"
        if not local_testing_mode
        else file_name
    )
    assert first_result.source_size is not None
    assert first_result.target_size is not None
    assert first_result.source_compression == "NONE"
    assert (
        first_result.target_compression == "GZIP" if not local_testing_mode else "NONE"
    )
    assert first_result.status == "UPLOADED"
    assert first_result.message == ""

    file_name = os.path.basename(path2)
    with open(path2, "rb") as fd:
        second_result = session.file.put_stream(
            fd, f"{stage_with_prefix}/{file_name}", auto_compress=False
        )
    assert second_result.source == file_name
    assert second_result.target == file_name
    assert second_result.source_size is not None
    assert second_result.target_size is not None
    assert second_result.source_compression == "NONE"
    assert second_result.target_compression == "NONE"
    assert second_result.status == "UPLOADED"
    assert second_result.message == ""

    # PUT file at path3 without "@" in stageLocation
    file_name = os.path.basename(path3)
    with open(path3, "rb") as fd:
        third_result = session.file.put_stream(
            fd,
            f"{temp_stage}/{stage_prefix}/{file_name}",
            auto_compress=not local_testing_mode,
        )
    assert third_result.source == file_name
    assert (
        third_result.target == file_name + ".gz"
        if not local_testing_mode
        else file_name
    )
    assert third_result.source_size is not None
    assert third_result.target_size is not None
    assert third_result.source_compression == "NONE"
    assert (
        third_result.target_compression == "GZIP" if not local_testing_mode else "NONE"
    )
    assert third_result.status == "UPLOADED"
    assert third_result.message == ""

    # test auto_detect to gzip
    file_name = os.path.basename(path4)
    with open(path4, "rb") as fd:
        fourth_result = session.file.put_stream(
            fd, f"{stage_with_prefix}/{file_name}", auto_compress=not local_testing_mode
        )
    assert fourth_result.source == file_name
    assert fourth_result.target == file_name
    assert fourth_result.source_size is not None
    assert fourth_result.target_size is not None
    assert (
        fourth_result.source_compression == "GZIP" if not local_testing_mode else "NONE"
    )
    assert (
        fourth_result.target_compression == "GZIP" if not local_testing_mode else "NONE"
    )
    assert fourth_result.status == "UPLOADED"
    assert fourth_result.message == ""


def test_put_stream_with_one_file_twice(session, temp_stage, path1, local_testing_mode):
    stage_prefix = f"prefix_{random_alphanumeric_name()}"
    stage_with_prefix = f"@{temp_stage}/{stage_prefix}"
    file_name = os.path.basename(path1)
    fd = open(path1, "rb")
    session.file.put_stream(
        fd, f"{stage_with_prefix}/{file_name}", auto_compress=not local_testing_mode
    )

    # put same file again
    second_result = session.file.put_stream(
        fd,
        f"{stage_with_prefix}/{file_name}",
        overwrite=False,
        auto_compress=not local_testing_mode,
    )
    fd.close()
    assert second_result.source == file_name
    assert (
        second_result.target == f"{file_name}.gz"
        if not local_testing_mode
        else file_name
    )
    # On GCP, the files are not skipped if target file already exists
    assert second_result.source_size in (10, 11) if not local_testing_mode else (10,)
    assert second_result.target_size in (0, 32) if not local_testing_mode else (10,)
    assert second_result.source_compression == "NONE"
    assert (
        second_result.target_compression == "GZIP" if not local_testing_mode else "NONE"
    )
    assert (
        second_result.status in ("SKIPPED", "UPLOADED")
        if not local_testing_mode
        else ("SKIPPED",)
    )
    assert second_result.message == ""


def test_put_stream_negative(session, temp_stage, path1, local_testing_mode):
    stage_prefix = f"prefix_{random_alphanumeric_name()}"
    stage_with_prefix = f"@{temp_stage}/{stage_prefix}"
    file_name = os.path.basename(path1)
    fd = open(path1, "rb")

    with pytest.raises(ValueError) as ex_info:
        session.file.put_stream(fd, "", auto_compress=not local_testing_mode)
    assert "stage_location cannot be empty" in str(ex_info)

    with pytest.raises(ValueError) as ex_info:
        session.file.put_stream(
            fd, stage_with_prefix + "/", auto_compress=not local_testing_mode
        )
    assert "stage_location should end with target filename" in str(ex_info)

    fd.close()
    if is_in_stored_procedure():
        with pytest.raises(ValueError) as ex_info:
            session.file.put_stream(
                fd,
                f"{stage_with_prefix}/{file_name}",
                auto_compress=not local_testing_mode,
            )
        assert "seek of closed file" in str(ex_info)
    else:
        with pytest.raises(
            SnowparkUploadFileException if not local_testing_mode else ValueError
        ) as ex_info:
            session.file.put_stream(
                fd,
                f"{stage_with_prefix}/{file_name}",
                auto_compress=not local_testing_mode,
            )
        # TODO: SNOW-1235716 for error experience improvement
        assert ex_info.value.error_code == "1408" if not local_testing_mode else True


@pytest.mark.skip(reason="SNOW-3124765: Returns incorrect result in azure deployment.")
@pytest.mark.parametrize("with_file_prefix", [True, False])
def test_get_one_file(
    session,
    temp_stage,
    temp_target_directory,
    path1,
    with_file_prefix,
    local_testing_mode,
):
    stage_prefix = f"prefix_{random_alphanumeric_name()}"
    stage_with_prefix = f"@{temp_stage}/{stage_prefix}/"

    session.file.put(
        f"{'file://' if with_file_prefix else ''}{path1}",
        stage_with_prefix,
        auto_compress=not local_testing_mode,
    )
    stage_file_name = f"{stage_with_prefix}{os.path.basename(path1)}{'.gz' if not local_testing_mode else ''}"
    file_name = f"{os.path.basename(path1)}{'.gz' if not local_testing_mode else ''}"
    results = session.file.get(
        stage_file_name, str(temp_target_directory)
    )  # temp_target_directory
    results_with_statement_params = session.file.get(
        stage_file_name,
        str(temp_target_directory),
        statement_params={"SF_PARTNER": "FAKE_PARTNER"},
    )  # temp_target_directory
    try:
        assert len(results) == len(results_with_statement_params) == 1
        assert results[0].file == results_with_statement_params[0].file == file_name
        # 10/11 local testing; 54/55 legacy gzip FNAME; 30/31 V5 (no FNAME; 31 on CRLF)
        assert results[0].size in (
            (30, 31, 54, 55) if not local_testing_mode else (10, 11)
        ) and results_with_statement_params[0].size in (
            (30, 31, 54, 55) if not local_testing_mode else (10, 11)
        )
        assert (
            results[0].status == results_with_statement_params[0].status == "DOWNLOADED"
        )
        # Scala has encryption but python doesn't
        # assert results[0].encryption == "DECRYPTED"
        assert results[0].message == results_with_statement_params[0].message == ""
    finally:
        os.remove(f"{temp_target_directory}/{file_name}")


def test_get_multiple_files(
    session, temp_stage, temp_target_directory, path1, path2, path3, local_testing_mode
):
    stage_prefix = f"prefix_{random_alphanumeric_name()}"
    stage_with_prefix = f"@{temp_stage}/{stage_prefix}/"

    session.file.put(
        f"file://{path1}", stage_with_prefix, auto_compress=not local_testing_mode
    )
    session.file.put(
        f"file://{path2}", stage_with_prefix, auto_compress=not local_testing_mode
    )
    session.file.put(f"file://{path3}", stage_with_prefix, auto_compress=False)

    results = session.file.get(stage_with_prefix, str(temp_target_directory))

    path1 = f"{path1}{'.gz' if not local_testing_mode else ''}"
    path2 = f"{path2}{'.gz' if not local_testing_mode else ''}"
    try:
        assert len(results) == 3
        assert results[0].file == os.path.basename(path1)
        assert results[1].file == os.path.basename(path2)
        assert results[2].file == os.path.basename(path3)

        assert results[0].size in (
            (30, 31, 54, 55) if not local_testing_mode else (10, 11)
        )
        assert results[1].size in (
            (30, 31, 54, 55) if not local_testing_mode else (10, 11)
        )
        assert results[2].size in (10, 11)
    finally:
        os.remove(f"{temp_target_directory}/{os.path.basename(path1)}")
        os.remove(f"{temp_target_directory}/{os.path.basename(path2)}")
        os.remove(f"{temp_target_directory}/{os.path.basename(path3)}")


@pytest.mark.skipif(
    IS_IN_STORED_PROC, reason="SNOW-570941: get with pattern is not supported"
)
def test_get_with_pattern_and_relative_target_directory(
    session, temp_stage, temp_target_directory, path1, path2, path3, local_testing_mode
):
    stage_prefix = f"prefix_{random_alphanumeric_name()}"
    stage_with_prefix = f"@{temp_stage}/{stage_prefix}/"

    session.file.put(
        f"file://{path1}", stage_with_prefix, auto_compress=not local_testing_mode
    )
    session.file.put(
        f"file://{path2}", stage_with_prefix, auto_compress=not local_testing_mode
    )
    session.file.put(f"file://{path3}", stage_with_prefix, auto_compress=False)

    results = session.file.get(
        stage_with_prefix,
        str(temp_target_directory),
        pattern="'.*\\.csv\\.gz'" if not local_testing_mode else "'.*\\.csv'",
    )

    path1 = f"{path1}{'.gz' if not local_testing_mode else ''}"
    path2 = f"{path2}{'.gz' if not local_testing_mode else ''}"

    try:
        assert len(results) == 2 if not local_testing_mode else 3
        assert results[0].file == os.path.basename(path1)
        assert results[1].file == os.path.basename(path2)
    finally:
        os.remove(f"{temp_target_directory}/{os.path.basename(path1)}")
        os.remove(f"{temp_target_directory}/{os.path.basename(path2)}")

    results = session.file.get(
        stage_with_prefix, str(temp_target_directory), pattern="'.*file_3.*'"
    )
    try:
        assert len(results) == 1
        assert results[0].file == os.path.basename(path3)
    finally:
        os.remove(f"{temp_target_directory}/{os.path.basename(path3)}")


@pytest.mark.skip("Error 'max_workers must be greater than 0' on Azure and GCP")
def test_get_negative_test(
    session, temp_stage, temp_target_directory, path1, local_testing_mode
):
    stage_prefix = f"prefix_{random_alphanumeric_name()}"
    stage_with_prefix = f"@{temp_stage}/{stage_prefix}/"

    # Stage name doesn't exist, raise exception.
    with pytest.raises(SnowparkSQLException) as exec_info:
        session.file.get("@NOT_EXIST_STAGE_NAME_TEST", str(temp_target_directory))
    assert "does not exist or not authorized." in str(exec_info.value)

    # If stage name exists but prefix doesn't exist, download nothing
    get_results = session.file.get(
        f"@{temp_stage}/not_exist_prefix_test/", str(temp_target_directory)
    )
    assert len(get_results) == 0

    put_results = session.file.put(path1, stage_with_prefix)
    assert len(put_results) == 1
    assert put_results[0].status == "UPLOADED"
    get_results = session.file.get(stage_with_prefix, "not_exist_target_test/test2")
    try:
        assert len(get_results) == 1
        assert get_results[0].status == "DOWNLOADED"
    finally:
        shutil.rmtree("not_exist_target_test")


@pytest.mark.skip(
    "Python connector doesn't have COLLISION in the result"
    "This error sometimes happen probably because python-connector doesn't handle file conflict well."
    "snowflake.connector.errors.OperationalError: 253002: FileNotFoundError(2, 'No such file or directory')"
)
def test_get_negative_test_file_name_collision(
    session, temp_stage, tmpdir_factory, path1
):
    stage_prefix = f"prefix_{random_alphanumeric_name()}"
    stage_with_prefix = f"@{temp_stage}/{stage_prefix}/"

    session.file.put(f"file://{path1}", stage_with_prefix + "prefix_1")
    session.file.put(f"file://{path1}", stage_with_prefix + "prefix_2")
    target_directory = tmpdir_factory.mktemp("collision_test_target")
    try:
        results = session.file.get(stage_with_prefix, f"file://{str(target_directory)}")
        assert len(results) == 2
        assert results[0].status == "DOWNLOADED"
        # GCP doesn't detect download collision
        assert (
            results[1].status == "COLLISION"
            and "has same name as" in results[1].message
        ) or (results[1].status == "DOWNLOADED" and results[1].message == "")
    finally:
        if not is_in_stored_procedure():
            shutil.rmtree(target_directory)


@pytest.mark.parametrize("auto_compress", [True, False])
@pytest.mark.parametrize("with_file_prefix", [True, False])
def test_get_stream(
    session, temp_stage, with_file_prefix, auto_compress, path1, local_testing_mode
):
    if local_testing_mode and auto_compress:
        pytest.skip("Local test does not support auto auto_compress")
    stage_prefix = f"prefix_{random_alphanumeric_name()}"
    stage_with_prefix = f"@{temp_stage}/{stage_prefix}/"

    put_result = session.file.put(
        f"{'file://' if with_file_prefix else ''}{path1}",
        stage_with_prefix,
        auto_compress=auto_compress,
    )
    with open(path1, "rb") as fd:
        file_content = fd.read()

    fd = session.file.get_stream(
        f"{stage_with_prefix}{put_result[0].target}", decompress=auto_compress
    )
    assert fd.read() == file_content
    fd.close()


def test_get_stream_negative(session, temp_stage):
    stage_prefix = f"prefix_{random_alphanumeric_name()}"
    stage_with_prefix = f"@{temp_stage}/{stage_prefix}/"

    with pytest.raises(ValueError) as ex_info:
        session.file.get_stream("   ")
    assert "stage_location cannot be empty" in str(ex_info)

    with pytest.raises(ValueError) as ex_info:
        session.file.get_stream(stage_with_prefix)
    assert "stage_location should end with target file name"

    if is_in_stored_procedure():
        pytest.skip("Skip in stored-proc to prevent XP failing whole test")
    with pytest.raises(SnowparkSQLException) as ex_info:
        session.file.get_stream(f"{stage_with_prefix}non_existing_file")
    assert "the file does not exist" in str(ex_info.value)


def test_quoted_local_file_name(
    session, temp_stage, tmp_path_factory, local_testing_mode
):
    stage_prefix = f"prefix_{random_alphanumeric_name()}"
    stage_with_prefix = f"'@{temp_stage}/{stage_prefix}/'"
    special_directory = tmp_path_factory.mktemp("dir !_")
    try:
        special_path1 = special_directory.joinpath("file_!.txt")
        special_path1.write_text("aaa")
        special_path2 = special_directory.joinpath("file_.txt")
        special_path2.write_text("bbb")
        put1 = session.file.put(
            f"'file://{Utils.escape_path(str(special_path1))}'",
            stage_with_prefix,
            auto_compress=not local_testing_mode,
        )
        assert len(put1) == 1
        put2 = session.file.put(
            f"'file://{Utils.escape_path(str(special_path2))}'",
            stage_with_prefix,
            auto_compress=not local_testing_mode,
        )
        assert len(put2) == 1

        dest_directory = tmp_path_factory.mktemp("dir !_")
        get1 = session.file.get(
            stage_with_prefix, f"'file://{Utils.escape_path(str(dest_directory))}'"
        )
        assert len(get1) == 2
        assert len(list(dest_directory.iterdir())) == 2
    finally:
        if not is_in_stored_procedure():
            shutil.rmtree(special_directory)


def test_path_with_special_chars(session, tmp_path_factory, local_testing_mode):
    stage_prefix = f"prefix_{random_alphanumeric_name()}"
    temp_stage = "s peci'al chars"
    if not local_testing_mode:
        Utils.create_stage(session, f'"{temp_stage}"', is_temporary=False)
    # windows does not support creating directory with name containing '"'
    stage_with_prefix = (
        f'"{temp_stage}"/{stage_prefix}/"'
        if not IS_WINDOWS
        else f'"{temp_stage}"/{stage_prefix}/dir'
    )
    special_directory = tmp_path_factory.mktemp("dir !_")
    try:
        special_path1 = special_directory.joinpath("file_!.txt")
        special_path1.write_text("aaa")
        special_path2 = special_directory.joinpath("file_.txt")
        special_path2.write_text("bbb")
        put1 = session.file.put(
            f"file://{Utils.escape_path(str(special_path1))}",
            stage_with_prefix,
            auto_compress=not local_testing_mode,
        )
        assert len(put1) == 1
        put2 = session.file.put(
            f"file://{Utils.escape_path(str(special_path2))}",
            stage_with_prefix,
            auto_compress=not local_testing_mode,
        )
        assert len(put2) == 1

        dest_directory = tmp_path_factory.mktemp("dir !_")
        get1 = session.file.get(
            stage_with_prefix, f"file://{Utils.escape_path(str(dest_directory))}"
        )
        assert len(get1) == 2
        assert len(list(dest_directory.iterdir())) == 2
    finally:
        if not local_testing_mode:
            Utils.drop_stage(session, temp_stage)
        if not is_in_stored_procedure():
            shutil.rmtree(special_directory)


@pytest.mark.skipif(
    "config.getoption('local_testing_mode', default=False)",
    reason="running sql query is not supported in local testing",
)
@pytest.mark.parametrize(
    "source_quote_mode,target_quote_mode,target_prefix,should_succeed",
    [
        ("unquoted", "unquoted", "q_unquoted", True),
        ("single", "single", "q_single", True),
        ("double", "double", "q_double", False),
        ("unquoted", "single", "q_mixed_1", True),
        ("single", "unquoted", "q_mixed_2", True),
    ],
)
def test_copy_files_stage_location_quote_modes(
    session,
    path1,
    source_quote_mode,
    target_quote_mode,
    target_prefix,
    should_succeed,
):
    source_stage = Utils.random_name_for_temp_object(TempObjectType.STAGE)
    target_stage = Utils.random_name_for_temp_object(TempObjectType.STAGE)

    def apply_quote_mode(location: str, mode: str) -> str:
        if mode == "single":
            return f"'{location}'"
        if mode == "double":
            return f'"{location}"'
        return location

    try:
        session.sql(f"create or replace temp stage {source_stage}").collect()
        session.sql(f"create or replace temp stage {target_stage}").collect()

        session.file.put(
            f"file://{path1}", f"@{source_stage}/source_prefix/", auto_compress=False
        )

        source_location = apply_quote_mode(
            f"@{source_stage}/source_prefix/", source_quote_mode
        )
        target_location = apply_quote_mode(
            f"@{target_stage}/{target_prefix}/", target_quote_mode
        )
        if should_succeed:
            copy_result = session.file.copy_files(
                source_location, target_location, detailed_output=False
            )
            assert copy_result == 1

            copied_files = session.file.list(f"@{target_stage}/{target_prefix}/")
            assert len(copied_files) == 1
        else:
            with pytest.raises(SnowparkSQLException, match="does not exist"):
                session.file.copy_files(
                    source_location, target_location, detailed_output=False
                )
    finally:
        session.sql(f"drop stage if exists {source_stage}").collect()
        session.sql(f"drop stage if exists {target_stage}").collect()


@pytest.mark.skipif(
    "config.getoption('local_testing_mode', default=False)",
    reason="running sql query is not supported in local testing",
)
def test_copy_files(session, path1, path2, path3):
    """Test basic COPY FILES functionality from one stage to another."""
    source_stage = Utils.random_name_for_temp_object(TempObjectType.STAGE)
    target_stage = Utils.random_name_for_temp_object(TempObjectType.STAGE)

    try:
        # Create stages
        session.sql(f"create or replace temp stage {source_stage}").collect()
        session.sql(f"create or replace temp stage {target_stage}").collect()

        # Upload files to source stage
        session.file.put(
            f"file://{path1}", f"@{source_stage}/prefix1/", auto_compress=False
        )
        session.file.put(
            f"file://{path2}", f"@{source_stage}/prefix1/", auto_compress=False
        )
        session.file.put(
            f"file://{path3}", f"@{source_stage}/prefix2/", auto_compress=False
        )

        # Copy all files from prefix1 to target stage
        copy_result = session.file.copy_files(
            f"@{source_stage}/prefix1/", f"@{target_stage}/copied/"
        )
        assert (
            all(s.startswith("copied/file_") for s in copy_result)
            and len(copy_result) == 2
        )

        # Copy all files from prefix2 to target stage with detailed_output=False
        assert (
            session.file.copy_files(
                f"@{source_stage}/prefix2/",
                f"@{target_stage}/copied2/",
                detailed_output=False,
            )
            == 1
        )

        file_name_1, file_name_2, file_name_3 = (
            os.path.basename(path1),
            os.path.basename(path2),
            os.path.basename(path3),
        )
        # two files in prefix1 but only copy one of them
        assert session.file.copy_files(
            f"@{source_stage}/prefix1/",
            f"@{target_stage}/copied3/",
            files=[file_name_1],
        ) == [f"copied3/{file_name_1}"]

        # two files in prefix1 but only copy one of them with a pattern
        assert session.file.copy_files(
            f"@{source_stage}/prefix1/",
            f"@{target_stage}/copied4/",
            pattern=".*file_2.*",
        ) == [f"copied4/{file_name_2}"]

        # copy files with dataframe
        df = session.create_dataframe(
            [[f"@{source_stage}/prefix1/{file_name_1}", "new_file_1"]],
            schema=["existing_url", "new_file_name"],
        )
        current_database = session.get_current_database().replace('"', "")
        current_schema = session.get_current_schema().replace('"', "")
        assert session.file.copy_files(df, f"@{target_stage}/copied5/") == [
            f"{current_database}.{current_schema}.{target_stage}/copied5/new_file_1"
        ]

        # copy files with dataframe of 1 column
        df = session.create_dataframe(
            [
                f"@{source_stage}/prefix1/{file_name_1}",
                f"@{source_stage}/prefix2/{file_name_3}",
            ],
            schema=["existing_url"],
        )
        assert session.file.copy_files(df, f"@{target_stage}/copied6/") == [
            f"{current_database}.{current_schema}.{target_stage}/copied6/prefix1/{file_name_1}",
            f"{current_database}.{current_schema}.{target_stage}/copied6/prefix2/{file_name_3}",
        ]

        # negative test: dataframe with 3 columns
        df = session.create_dataframe(
            [[f"@{source_stage}/prefix1/{file_name_1}", "new_file_1", "extra_column"]],
            schema=["existing_url", "new_file_name", "extra_column"],
        )
        with pytest.raises(
            SnowparkSQLException, match="exceeds maximum allowable number of columns"
        ):
            session.file.copy_files(df, f"@{target_stage}/copied7/")

        with pytest.raises(ValueError, match="files and pattern are not supported"):
            session.file.copy_files(
                df, f"@{target_stage}/copied7/", pattern="'.*file_2.*'"
            )

    finally:
        session.sql(f"drop stage if exists {source_stage}").collect()
        session.sql(f"drop stage if exists {target_stage}").collect()


@pytest.mark.skipif(
    "config.getoption('local_testing_mode', default=False)",
    reason="running sql query is not supported in local testing",
)
def test_remove(session, path1, path2, path3):
    """Test REMOVE functionality for deleting files from stages."""
    source_stage = Utils.random_name_for_temp_object(TempObjectType.STAGE)

    try:
        # Create stage
        session.sql(f"create or replace temp stage {source_stage}").collect()

        # Upload files to source stage
        session.file.put(
            f"file://{path1}", f"@{source_stage}/prefix1/", auto_compress=False
        )
        session.file.put(
            f"file://{path2}", f"@{source_stage}/prefix1/", auto_compress=False
        )
        session.file.put(
            f"file://{path3}", f"@{source_stage}/prefix2/", auto_compress=False
        )

        # Verify files are uploaded by listing them
        all_files = session.file.list(f"@{source_stage}/")
        assert len(all_files) == 3

        file_name_1, file_name_2, file_name_3 = (
            os.path.basename(path1),
            os.path.basename(path2),
            os.path.basename(path3),
        )
        # Remove a specific file with a pattern (remove files with "file_2" in name)
        removed_files = session.file.remove(
            f"@{source_stage}/prefix1/", pattern=f".*{file_name_2}.*"
        )
        assert len(removed_files) == 1 and file_name_2 in removed_files[0]

        # Verify one file was removed
        assert len(session.file.list(f"@{source_stage}/")) == 2

        # Remove all files from prefix1
        removed_files = session.file.remove(f"@{source_stage}/prefix1/")
        assert len(removed_files) == 1 and file_name_1 in removed_files[0]

        # Verify only files from prefix2 remain
        remaining_files = session.file.list(f"@{source_stage}/")
        assert len(remaining_files) == 1 and "prefix2" in remaining_files[0].name

        # Remove all remaining files
        removed_files = session.file.remove(f"@{source_stage}/")
        assert len(removed_files) == 1 and file_name_3 in removed_files[0]

        assert not session.file.remove(f"@{source_stage}/")  # No files to remove
        assert not session.file.list(f"@{source_stage}/")  # Verify no files remain

    finally:
        session.sql(f"drop stage if exists {source_stage}").collect()


@pytest.mark.skipif(
    "config.getoption('local_testing_mode', default=False)",
    reason="running sql query is not supported in local testing",
)
def test_list(session, path1, path2, path3):
    """Test LIST functionality for listing files from stages."""
    source_stage = Utils.random_name_for_temp_object(TempObjectType.STAGE)

    try:
        # Create stage
        session.sql(f"create or replace temp stage {source_stage}").collect()

        # Upload files to source stage
        session.file.put(
            f"file://{path1}", f"@{source_stage}/prefix1/", auto_compress=False
        )
        session.file.put(
            f"file://{path2}", f"@{source_stage}/prefix1/", auto_compress=False
        )
        session.file.put(
            f"file://{path3}", f"@{source_stage}/prefix2/", auto_compress=False
        )

        # List all files in the stage
        all_files_result = session.file.list(f"@{source_stage}/")
        assert len(all_files_result) == 3

        # Verify ListResult objects have expected attributes
        for file_result in all_files_result:
            assert (
                file_result.name.endswith(".csv")
                and file_result.size > 0
                and file_result.md5
                and file_result.sha1 is None
                and file_result.last_modified
            )

        # List files from specific prefix
        prefix1_files = session.file.list(f"@{source_stage}/prefix1/")
        assert len(prefix1_files) == 2
        for file_result in prefix1_files:
            assert "prefix1" in file_result.name

        prefix2_files = session.file.list(f"@{source_stage}/prefix2/")
        assert len(prefix2_files) == 1
        assert "prefix2" in prefix2_files[0].name

        # List files with pattern - find files containing "file_2"
        file_name_2 = os.path.basename(path2)
        pattern_files = session.file.list(f"@{source_stage}/", pattern=".*file_2.*")
        assert len(pattern_files) == 1 and file_name_2 in pattern_files[0].name

        # List files with a pattern that matches multiple files
        pattern_files_multi = session.file.list(
            f"@{source_stage}/", pattern=".*file_.*"
        )
        assert len(pattern_files_multi) == 3  # Should match all files

        # List files with a pattern that matches no files
        no_match_files = session.file.list(
            f"@{source_stage}/", pattern=".*nonexistent.*"
        )
        assert not no_match_files

    finally:
        session.sql(f"drop stage if exists {source_stage}").collect()


@pytest.mark.skipif(IS_IN_STORED_PROC, reason="Not supported in stored procedure")
def test_refresh_directory(session, path1, path2, local_testing_mode):
    if local_testing_mode:
        pytest.skip("Directory tables are not supported in local testing")
    stage = Utils.random_stage_name()
    try:
        session.sql(f"create temp stage {stage} directory = (enable = true)").collect()
        session.file.put(path1, f"@{stage}/a", auto_compress=False)
        session.file.put(path2, f"@{stage}/b", auto_compress=False)
        assert session.directory(stage).count() == 0

        # Refresh only one subpath
        result = session.file.refresh_directory(stage, subpath="a")
        assert len(result) == 1
        assert "/a/" in result[0]["file"]
        assert session.directory(stage).count() == 1

        # Refresh everything; a leading "@" is accepted
        session.file.refresh_directory(f"@{stage}")
        assert session.directory(stage).count() == 2

        # Removed files disappear after a refresh
        session.file.remove(f"@{stage}/a")
        session.file.refresh_directory(stage)
        paths = [r[0] for r in session.directory(stage).collect()]
        assert len(paths) == 1 and paths[0].startswith("b/")

        # Subpath with a quote is escaped rather than breaking the statement
        assert session.file.refresh_directory(stage, subpath="it's") == []

        # statement_params reach the query
        tag = f"refresh_directory_{Utils.random_alphanumeric_str(8)}"
        session.file.refresh_directory(stage, statement_params={"QUERY_TAG": tag})
        Utils.assert_executed_with_query_tag(session, tag)
    finally:
        Utils.drop_stage(session, stage)


def test_refresh_directory_invalid_stage_name(session, local_testing_mode):
    if local_testing_mode:
        pytest.skip("Directory tables are not supported in local testing")
    with pytest.raises(SnowparkClientException):
        session.file.refresh_directory("mystage; drop table t")


@pytest.mark.skipif(IS_IN_STORED_PROC, reason="Not supported in stored procedure")
def test_put_stream_statement_params(session, local_testing_mode):
    if local_testing_mode:
        pytest.skip("Query history is not supported in local testing")
    import io

    stage = Utils.random_stage_name()
    tag = f"put_stream_{Utils.random_alphanumeric_str(8)}"
    try:
        Utils.create_stage(session, stage, is_temporary=True)
        session.file.put_stream(
            io.BytesIO(b"abc"),
            f"@{stage}/f.txt",
            auto_compress=False,
            statement_params={"QUERY_TAG": tag},
        )
        Utils.assert_executed_with_query_tag(session, tag)
    finally:
        Utils.drop_stage(session, stage)
