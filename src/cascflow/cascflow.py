import configparser
import copy
import http.client
import logging
import logging.config
import os
import shutil
import time

from pathlib import Path
from typing import Callable, TypeVar, overload
from urllib.parse import urlparse

import backoff
import boto3
import requests
import urllib3

from decouple import Csv, Undefined, undefined  # pypi: python-decouple

_T1 = TypeVar("_T1")
_T2 = TypeVar("_T2")


class ValidationFailed(RuntimeError):
    """A check of the files, deliveries, or settings found problems, and
    has already logged each one. They are for an archivist or operator to
    fix, not a bug, so a command line that catches this can exit with
    those messages alone rather than a traceback."""

# global config instance - can be overridden by consuming applications
_config = None


def get_config():
    """Get the config instance, importing default if none set."""
    global _config
    if _config is None:
        from decouple import config

        _config = config
    return _config


def set_config(config_instance):
    """Set a custom config instance for the library to use."""
    global _config
    _config = config_instance


# convenience function for backward compatibility
@overload
def config(option: str, cast: Undefined = undefined, default: Undefined = undefined) -> str: ...
@overload
def config(option: str, default: _T1, cast: Undefined = undefined) -> str | _T1: ...
@overload
def config(option: str, cast: Callable[..., _T1], default: Undefined = undefined) -> _T1: ...
@overload
def config(option: str, cast: Callable[..., _T1], default: _T2 = undefined) -> _T1 | _T2: ...
def config(*args, **kwargs):
    """Access configuration values through the current config instance."""
    return get_config()(*args, **kwargs)


logger = logging.getLogger(__name__)
logger.addHandler(logging.NullHandler())


def setup_logging(config_file="logging.conf"):
    config_path = Path(config_file)
    if config_path.exists():
        config = configparser.ConfigParser()
        try:
            config.read(config_file)
            logging.config.fileConfig(config_file)
        except Exception as e:
            print(f"ERROR READING {config_file}: {e}")
            fallback_logging()
    else:
        fallback_logging()


def fallback_logging():
    logging.basicConfig(
        level=logging.DEBUG,
        format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
    )
    print("LOGGING CONFIGURED USING basicConfig FALLBACK")


def ark_base_compact_name(external_ark_url: str) -> str:
    """Return the ARK Base Compact Name (e.g. "ark:77914/b3xq7z") from a
    full resolvable ARK URL (e.g. "https://n2t.net/ark:77914/b3xq7z")."""
    return "ark:" + external_ark_url.split("ark:", 1)[1]


def digital_object_id_for_archival_object(archival_object: dict) -> str:
    """Return the digital_object_id to use for archival_object's
    digital_object, derived from its ARK. Raises if archival_object has no
    external_ark_url yet -- an ARK must be minted before a digital_object
    can be created or updated for it."""
    external_ark_url = archival_object.get("external_ark_url")
    if not external_ark_url:
        raise ValueError(
            "❌ CANNOT DETERMINE digital_object_id: NO external_ark_url ON "
            f"ARCHIVAL OBJECT: {archival_object.get('component_id', archival_object.get('uri', ''))}"
        )
    return ark_base_compact_name(external_ark_url)


def update_digital_object(uri, data):
    # raises an HTTPError exception if unsuccessful
    response = archivesspace_post(uri, data)
    logger.debug(f"🐞 RESPONSE: {response.json()}")
    response.raise_for_status()
    return response


# Canonical order for a digital_object's file_versions. image-thumbnail
# must lead (ArchivesSpace's representative-image linking in the public UI
# depends on it); the rest is Caltech convention: Persistent-URL and
# Web-Access are Alchemist's, OCFL-Object-Root is Distillery's
# preservation entry, OCFL-Object-Inventory is Assayer’s S3 entry (the
# confirmed version’s inventory.json; Assayer writes it directly and orders
# it with sort_file_versions()), BagIt-Tag-Manifest is Distillery’s entry
# for an ArchivesIntake backup bag’s S3 copy, and
# URL-Redirected is a legacy use_statement some older records still carry.
# A value nothing currently writes still belongs here: the point is to
# order whatever a record may already carry.
FILE_VERSION_USE_STATEMENT_ORDER = [
    "image-thumbnail",
    "Persistent-URL",
    "Web-Access",
    "OCFL-Object-Root",
    "OCFL-Object-Inventory",
    "BagIt-Tag-Manifest",
    "URL-Redirected",
]


def sort_file_versions(file_versions: list) -> list:
    """Return file_versions sorted into FILE_VERSION_USE_STATEMENT_ORDER.
    file_versions sharing a use_statement keep their relative order (stable
    sort); an unrecognized use_statement sorts after all recognized ones."""

    def sort_key(file_version):
        try:
            return FILE_VERSION_USE_STATEMENT_ORDER.index(
                file_version.get("use_statement")
            )
        except ValueError:
            return len(FILE_VERSION_USE_STATEMENT_ORDER)

    return sorted(file_versions, key=sort_key)


def save_digital_object_file_versions(
    archival_object, new_file_versions, publish: bool | None = None
):
    """Merge `new_file_versions` into the archival object’s digital object.

    `publish` sets the digital object’s own `publish` flag when it is `True`
    or `False`. With `None`, the flag keeps whatever value the record already
    has, so a caller that only adds file versions doesn’t change whether the
    digital object is public.
    """
    for instance in archival_object["instances"]:
        if "digital_object" in instance.keys():
            # ASSUMPTION: only one digital_object exists per archival_object
            # TODO handle multiple digital_objects per archival_object
            # Re-fetch fresh rather than trusting archival_object's embedded
            # digital_object["_resolved"] snapshot: that snapshot's
            # lock_version can go stale by the time this runs (e.g. an
            # archival_object save in between can bump the linked
            # digital_object's lock_version), which 409s the update below.
            digital_object = archivesspace_get(instance["digital_object"]["ref"]).json()
            existing_file_versions = digital_object.get("file_versions")
            our_ark = digital_object_id_for_archival_object(archival_object)
            # create temporary dictionary of new_file_version values keyed by file_uri
            new_file_uri_values = {
                new_file_version["file_uri"]: new_file_version
                for new_file_version in new_file_versions
            }
            # Each canonical use_statement belongs to the pipeline that writes
            # it, so a caller retires only existing entries of a
            # use_statement it is writing now, plus entries with no canonical
            # use_statement (hand-entered or pre-pipeline links). Without
            # this, Distillery saving only its OCFL-Object-Root unpublishes
            # Alchemist's thumbnail and web-access entries.
            new_use_statements = {
                new_file_version.get("use_statement")
                for new_file_version in new_file_versions
            }
            # add existing_file_version values to new_file_uri_values if file_uri not already present
            for existing_file_version in existing_file_versions:
                if existing_file_version["file_uri"] in new_file_uri_values:
                    continue
                existing_use_statement = existing_file_version.get("use_statement")
                if (
                    existing_use_statement not in FILE_VERSION_USE_STATEMENT_ORDER
                    or existing_use_statement in new_use_statements
                ):
                    existing_file_version["publish"] = False
                    existing_file_version["is_representative"] = False
                    # An image-thumbnail/Web-Access entry whose file_uri doesn't
                    # carry our_ark predates this object's ARK migration (as
                    # opposed to one merely superseded by a newer same-scheme
                    # entry) -- relabel it so it sorts last (via
                    # FILE_VERSION_USE_STATEMENT_ORDER) as a legacy redirect
                    # target rather than clutter among current entries.
                    if (
                        existing_file_version.get("use_statement")
                        in ("image-thumbnail", "Web-Access")
                        and our_ark not in existing_file_version["file_uri"]
                    ):
                        existing_file_version["use_statement"] = "URL-Redirected"
                new_file_uri_values[existing_file_version["file_uri"]] = (
                    existing_file_version
                )
            # discard keys and create list of unique file_version dictionaries
            file_versions = sort_file_versions(list(new_file_uri_values.values()))
            digital_object["digital_object_id"] = our_ark
            digital_object["title"] = archival_object["title"]
            digital_object["file_versions"] = file_versions
            if publish is not None:
                digital_object["publish"] = publish
            update_digital_object(digital_object["uri"], digital_object).json()


def create_digital_object(archival_object, digital_object_type=""):
    digital_object = {}
    digital_object_uri = ""
    digital_object["digital_object_id"] = digital_object_id_for_archival_object(
        archival_object
    )  # required
    digital_object["title"] = archival_object["title"]  # required
    if digital_object_type:
        digital_object["digital_object_type"] = digital_object_type
    # NOTE leaving created digital objects unpublished
    # digital_object['publish'] = True

    digital_object_post_response = archivesspace_post(
        "/repositories/2/digital_objects", digital_object
    )
    # example success response:
    # {
    #     "id": 9189,
    #     "lock_version": 0,
    #     "stale": true,
    #     "status": "Created",
    #     "uri": "/repositories/2/digital_objects/9189",
    #     "warnings": []
    # }
    # example error response:
    # {
    #     "error": {
    #         "digital_object_id": [
    #             "Must be unique"
    #         ]
    #     }
    # }
    # TODO check for existing digital_object_id in validate()
    if "error" in digital_object_post_response.json():
        if "digital_object_id" in digital_object_post_response.json()["error"]:
            if (
                "Must be unique"
                in digital_object_post_response.json()["error"]["digital_object_id"]
            ):
                raise ValueError(
                    f"❌ NON-UNIQUE DIGITAL_OBJECT_ID: {digital_object['digital_object_id']}"
                )
        else:
            raise RuntimeError(
                f"❌ UNEXPECTED ERROR: {digital_object_post_response.json()}"
            )
    else:
        digital_object_uri = digital_object_post_response.json()["uri"]
        logger.info(
            f"✳️ DIGITAL OBJECT CREATED: [{digital_object['title']}]({str(config('ARCHIVESSPACE_STAFF_URL')).rstrip('/')}/resolve/readonly?uri={digital_object_uri})"
        )

    # set up a digital object instance to add to the archival object
    digital_object_instance = {
        "instance_type": "digital_object",
        "digital_object": {"ref": digital_object_uri},
    }
    # add digital object instance to archival object
    archival_object["instances"].append(digital_object_instance)
    # post updated archival object
    archival_object_post_response = archivesspace_post(
        archival_object["uri"], archival_object
    )
    logger.debug(
        f"☑️  ARCHIVAL OBJECT UPDATED: {archival_object_post_response.json()['uri']}"
    )

    # TODO investigate how to roll back adding digital object to archival object

    # find_archival_object() again to include digital object instance
    archival_object = find_archival_object(archival_object["component_id"])

    return digital_object_uri, archival_object


def initialize_batch_directory(source_volume, batch_set_id, pipeline):
    source_path = Path(config("SOURCE_MOUNT_PARENT")).joinpath(
        source_volume, config("RELATIVE_SOURCE_DIRECTORY")
    )
    logger.debug(f"🐞 SOURCE_PATH: {source_path}")
    batch_directory = Path(config("SOURCE_MOUNT_PARENT")).joinpath(
        source_volume, config("RELATIVE_BATCH_DIRECTORY"), f"{batch_set_id}--{pipeline}"
    )
    logger.debug(f"🐞 BATCH_DIRECTORY: {batch_directory}")
    batch_directory.mkdir(parents=True, exist_ok=True)
    Path(source_path).rename(batch_directory.joinpath("STAGE_1_INITIAL"))
    batch_directory.joinpath("STAGE_2_WORKING").mkdir(parents=True, exist_ok=True)
    batch_directory.joinpath("STAGE_3_COMPLETE").mkdir(parents=True, exist_ok=True)
    Path(source_path).mkdir()
    return batch_directory


def move_to_stage_2(path_obj: Path, batch_directory: Path):
    """Move the path object to the STAGE_2_WORKING directory."""
    logger.debug(f"🐞 PATH_OBJ: {path_obj}")
    logger.debug(f"🐞 BATCH_DIRECTORY: {batch_directory}")
    return path_obj.rename(
        batch_directory.joinpath("STAGE_2_WORKING").joinpath(path_obj.name)
    )


def move_to_stage_3(path_obj: Path, batch_directory: Path):
    """Move the path object to the STAGE_3_COMPLETE directory."""
    logger.debug(f"🐞 PATH_OBJ: {path_obj}")
    logger.debug(f"🐞 BATCH_DIRECTORY: {batch_directory}")
    return path_obj.rename(
        batch_directory.joinpath("STAGE_3_COMPLETE").joinpath(path_obj.name)
    )


def get_arrangement(archival_object):
    """Return a dictionary of the arragement levels for an archival object.

    EXAMPLES:
    arrangement["repository_name"]
    arrangement["repository_code"]
    arrangement["archival_object_display_string"]
    arrangement["archival_object_level"]
    arrangement["archival_object_title"]
    arrangement["collection_title"]
    arrangement["collection_id"]
    arrangement["collection_uri"]
    arrangement["series_display_string"]
    arrangement["series_id"]
    arrangement["series_title"]
    arrangement["series_uri"]
    arrangement["subseries_display_string"]
    arrangement["subseries_id"]
    arrangement["subseries_title"]
    arrangement["subseries_uri"]
    arrangement["file_display_string"]
    arrangement["file_id"]
    arrangement["file_title"]
    arrangement["file_uri"]
    """
    try:
        # TODO document assumptions about arrangement
        arrangement = {}
        arrangement["repository_name"] = archival_object["repository"]["_resolved"][
            "name"
        ]
        arrangement["repository_code"] = archival_object["repository"]["_resolved"][
            "repo_code"
        ]
        arrangement["archival_object_display_string"] = archival_object[
            "display_string"
        ]
        arrangement["archival_object_level"] = archival_object["level"]
        arrangement["archival_object_title"] = archival_object.get("title")
        for ancestor in archival_object["ancestors"]:
            if ancestor["level"] == "collection":
                arrangement["collection_title"] = ancestor["_resolved"]["title"]
                arrangement["collection_id"] = ancestor["_resolved"]["id_0"]
                arrangement["collection_uri"] = ancestor["ref"]
            elif ancestor["level"] == "series":
                arrangement["series_display_string"] = ancestor["_resolved"][
                    "display_string"
                ]
                arrangement["series_id"] = ancestor["_resolved"].get("component_id")
                arrangement["series_title"] = ancestor["_resolved"].get("title")
                arrangement["series_uri"] = ancestor["ref"]
            elif ancestor["level"] == "subseries":
                arrangement["subseries_display_string"] = ancestor["_resolved"][
                    "display_string"
                ]
                arrangement["subseries_id"] = ancestor["_resolved"].get("component_id")
                arrangement["subseries_title"] = ancestor["_resolved"].get("title")
                arrangement["subseries_uri"] = ancestor["ref"]
            elif ancestor["level"] == "file":
                arrangement["file_display_string"] = ancestor["_resolved"][
                    "display_string"
                ]
                arrangement["file_id"] = ancestor["_resolved"].get("component_id")
                arrangement["file_title"] = ancestor["_resolved"].get("title")
                arrangement["file_uri"] = ancestor["ref"]
        logger.debug("☑️  ARRANGEMENT LEVELS AGGREGATED")
        return arrangement
    except:
        logger.exception("‼️")
        raise


def execute(source_volume: str, batch_set_id: str, pipeline: str):
    batch_directory = initialize_batch_directory(source_volume, batch_set_id, pipeline)
    ## delete any FILES_TO_REMOVE
    for f in batch_directory.glob("**/*"):
        if f.is_file() and f.name in (
            config("FILES_TO_REMOVE", default=None, cast=Csv()) or []
        ):
            f.unlink()
    ## THE LOOP THAT HAS EVERYTHING IN IT
    for stage_1_path_obj in sorted(
        batch_directory.joinpath("STAGE_1_INITIAL").iterdir(), key=lambda obj: obj.name
    ):
        archival_object = find_archival_object(stage_1_path_obj.stem)
        logger.info(
            f"☑️ ARCHIVAL OBJECT: [{archival_object['component_id']}]({str(config('ARCHIVESSPACE_STAFF_URL')).rstrip('/')}/resolve/readonly?uri={archival_object['uri']})"
        )
        archival_object = enrich_ancestors(archival_object)
        arrangement = get_arrangement(archival_object)
        stage_2_path_obj = move_to_stage_2(stage_1_path_obj, batch_directory)
        if stage_2_path_obj.is_file():
            filepaths = [stage_2_path_obj]
        elif stage_2_path_obj.is_dir():
            filepaths = [i for i in stage_2_path_obj.iterdir() if i.is_file()]
        else:
            filepaths = []
        yield batch_directory, stage_2_path_obj, filepaths, archival_object, arrangement


# Global session for ArchivesSpace API
archivesspace_session: requests.Session | None = None


def ensure_archivesspace_connection(func):
    """Decorator to ensure archivesspace session is established before function call."""

    def wrapper(*args, **kwargs):
        global archivesspace_session
        if archivesspace_session is None:
            establish_archivesspace_session()
        return func(*args, **kwargs)

    return wrapper


def establish_archivesspace_session():
    """Establish a requests.Session authenticated with ArchivesSpace API."""
    global archivesspace_session
    session = requests.Session()
    baseurl = config("ARCHIVESSPACE_API_URL")
    username = config("ARCHIVESSPACE_USERNAME")
    password = config("ARCHIVESSPACE_PASSWORD")
    login_url = f"{baseurl}/users/{username}/login"
    logger.debug("🐞 ESTABLISHING A SESSION TO ARCHIVESSPACE")
    try:
        resp = session.post(login_url, data={"password": password})
        resp.raise_for_status()
        if resp.json().get("session"):
            session.headers.update({"X-ArchivesSpace-Session": resp.json()["session"]})
            logger.debug(f"🐞 SESSION TO ARCHIVESSPACE ESTABLISHED: {baseurl}")
        else:
            raise RuntimeError(f"❌ LOGIN FAILED: {resp.text}")
    except Exception as e:
        logger.error(f"❌ FAILED TO ESTABLISH ARCHIVESSPACE SESSION: {e}")
        raise
    archivesspace_session = session
    return


s3_client = None


def ensure_s3_connection(func):
    """Decorator to ensure S3 connection is established before function call."""

    def wrapper(*args, **kwargs):
        global s3_client
        if s3_client is None:
            establish_s3_connection()
        return func(*args, **kwargs)

    return wrapper


def establish_s3_connection():
    global s3_client
    s3_client = boto3.client(
        "s3",
        aws_access_key_id=config("AWS_ACCESS_KEY_ID"),
        aws_secret_access_key=config("AWS_SECRET_ACCESS_KEY"),
    )
    logger.debug("🐞 CONNECTION TO S3 ESTABLISHED")
    return s3_client


@ensure_s3_connection
def s3_get_object(bucket, key):
    """Get an object from S3."""
    assert s3_client is not None, "🐞 s3_client cannot be None"
    try:
        response = s3_client.get_object(Bucket=bucket, Key=key)
        return response
    except s3_client.exceptions.NoSuchKey:
        logger.error(f"❌ OBJECT NOT FOUND: {key} in {bucket}")
        return None
    except Exception as e:
        logger.error(f"❌ ERROR GETTING OBJECT: {e}")
        raise e


@ensure_s3_connection
def s3_put_object(
    bucket: str,
    key: str,
    body=b"",
    content_type: str = "",
    website_redirect_location: str = "",
):
    """Put an object to S3."""
    assert s3_client is not None, "🐞 s3_client cannot be None"
    try:
        kwargs = {"Bucket": bucket, "Key": key}
        if body:
            kwargs["Body"] = body
        if content_type:
            kwargs["ContentType"] = content_type
        if website_redirect_location:
            kwargs["WebsiteRedirectLocation"] = website_redirect_location
        response = s3_client.put_object(**kwargs)
        logger.debug(f"☑️ OBJECT PUT TO S3: {bucket}/{key}")
        return response
    except Exception as e:
        logger.error(f"❌ ERROR PUTTING OBJECT: {e}")
        raise e


@ensure_s3_connection
def s3_copy_object(bucket: str, source_key: str, dest_key: str):
    """Copy an object to a new key within the same S3 bucket."""
    assert s3_client is not None, "🐞 s3_client cannot be None"
    try:
        response = s3_client.copy_object(
            Bucket=bucket, CopySource={"Bucket": bucket, "Key": source_key}, Key=dest_key
        )
        logger.debug(f"☑️ OBJECT COPIED IN S3: {bucket}/{source_key} -> {bucket}/{dest_key}")
        return response
    except Exception as e:
        logger.error(f"❌ ERROR COPYING OBJECT: {e}")
        raise e


@ensure_s3_connection
def s3_list_object_keys(bucket: str, prefix: str) -> list[str]:
    """List all object keys in bucket under prefix (paginated)."""
    assert s3_client is not None, "🐞 s3_client cannot be None"
    keys = []
    paginator = s3_client.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        for obj in page.get("Contents", []):
            keys.append(obj["Key"])
    return keys


def invalidate_cloudfront_paths(
    distribution: str, paths: list | None = None, caller_reference: str = ""
) -> None:
    """Create a CloudFront invalidation and block until it completes.

    `distribution` is always required -- callers use different
    distribution ID settings (e.g. a resolver, IIIF, or public-access
    distribution), so there's no single sensible default to fall back to
    here. Blocks synchronously (CloudFront invalidations commonly take
    several minutes), so callers processing many paths should accumulate
    them and invalidate once, not call this per item.
    """
    if not caller_reference:
        caller_reference = str(time.time())
    cloudfront_client = boto3.client(
        "cloudfront",
        aws_access_key_id=config("AWS_ACCESS_KEY_ID"),
        aws_secret_access_key=config("AWS_SECRET_ACCESS_KEY"),
    )
    if paths is None:
        paths = ["/*"]
    # https://boto3.amazonaws.com/v1/documentation/api/latest/reference/services/cloudfront/client/create_invalidation.html
    response = cloudfront_client.create_invalidation(
        DistributionId=distribution,
        InvalidationBatch={
            "Paths": {"Quantity": len(paths), "Items": paths},
            "CallerReference": caller_reference,
        },
    )
    logger.debug(f"🐞 CLOUDFRONT INVALIDATION RESPONSE: {response}")
    # https://boto3.amazonaws.com/v1/documentation/api/latest/reference/services/cloudfront/waiter/InvalidationCompleted.html
    waiter = cloudfront_client.get_waiter("invalidation_completed")
    logger.debug("🐞 WAITING ON CLOUDFRONT INVALIDATION")
    waiter.wait(
        DistributionId=distribution,
        Id=response["Invalidation"]["Id"],
    )
    logger.debug("🐞 CLOUDFRONT INVALIDATION COMPLETE")


@backoff.on_exception(
    backoff.expo,
    (
        http.client.RemoteDisconnected,
        urllib3.exceptions.ProtocolError,
        urllib3.exceptions.NewConnectionError,
        urllib3.exceptions.MaxRetryError,
        requests.exceptions.ConnectionError,
    ),
    max_time=1800,
)
@ensure_archivesspace_connection
def archivesspace_get(uri, params=None):
    global archivesspace_session
    assert archivesspace_session is not None, "🐞 archivesspace_session cannot be None"
    baseurl = config("ARCHIVESSPACE_API_URL")
    url = baseurl.rstrip("/") + uri
    if params:
        return archivesspace_session.get(url, params=params)
    else:
        return archivesspace_session.get(url)


@backoff.on_exception(
    backoff.expo,
    (
        http.client.RemoteDisconnected,
        urllib3.exceptions.ProtocolError,
        urllib3.exceptions.NewConnectionError,
        urllib3.exceptions.MaxRetryError,
        requests.exceptions.ConnectionError,
    ),
    max_time=1800,
)
@ensure_archivesspace_connection
def archivesspace_post(uri, obj):
    global archivesspace_session
    assert archivesspace_session is not None, "🐞 archivesspace_session cannot be None"
    baseurl = config("ARCHIVESSPACE_API_URL")
    url = baseurl.rstrip("/") + uri
    return archivesspace_session.post(url, json=obj)


def find_archival_object(component_id):
    """Returns a dict of the archival object data for a given component_id.

    Raises a ValueError if no archival object is found or if multiple archival
    objects are found.
    """
    find_uri = (
        f"/repositories/2/find_by_id/archival_objects?component_id[]={component_id}"
    )
    find_by_id_response = archivesspace_get(find_uri)
    matches = find_by_id_response.json()["archival_objects"]
    if len(matches) < 1:
        raise ValueError(f"❌ ARCHIVAL OBJECT NOT FOUND: {component_id}")
    elif len(matches) > 1:
        refs = ", ".join(match["ref"] for match in matches)
        raise ValueError(f"❌ MULTIPLE ARCHIVAL OBJECTS FOUND: {component_id} ({refs})")
    else:
        archival_object = archivesspace_get(
            matches[0]["ref"]
            + "?resolve[]=ancestors"
            + "&resolve[]=digital_object"
            + "&resolve[]=linked_agents"
            + "&resolve[]=repository"
            + "&resolve[]=subjects"
            + "&resolve[]=top_container"
        ).json()
        logger.debug(f"🐞 ARCHIVAL OBJECT FOUND: {component_id}")
        return archival_object



# How far back find_accession() looks in the database for accessions the
# search index may not have caught up with yet.
RECENT_ACCESSION_SECONDS = 7 * 24 * 60 * 60


def accession_identifier(accession: dict) -> str:
    """Return an accession’s identifier as ArchivesSpace displays it: its
    filled parts joined with hyphens, for example "2023-00018-FIC"."""
    return "-".join(
        accession[part]
        for part in ("id_0", "id_1", "id_2", "id_3")
        if accession.get(part)
    )


def find_accession(
    identifier: str, recent_seconds: int = RECENT_ACCESSION_SECONDS
) -> dict:
    """Return the accession whose identifier, its parts joined with hyphens
    as ArchivesSpace displays it, is exactly `identifier`, for example
    "2023-00018-FIC". "2023-00018" doesn’t find "2023-00018-FIC".

    ArchivesSpace’s find_by_id has no route for accessions, so candidates
    come from two places: the search index, and the database’s list of
    accessions modified in the last `recent_seconds`, which finds a new
    accession the index hasn’t reached yet. Each candidate is fetched and
    kept only if its own identifier matches, so a search hit for a deleted
    or renumbered accession doesn’t count.

    Raises a ValueError if no accession or more than one matches.
    """
    if '"' in identifier or "\\" in identifier:
        raise ValueError(f"❌ INVALID ACCESSION IDENTIFIER: {identifier!r}")
    repository_id = config("ARCHIVESSPACE_REPOSITORY_ID", default="2")
    matches: dict[str, dict] = {}

    response = archivesspace_get(
        f"/repositories/{repository_id}/search",
        params={
            "q": f'identifier:"{identifier}"',
            "type[]": "accession",
            "page": 1,
            "page_size": 10,
        },
    )
    response.raise_for_status()
    for result in response.json()["results"]:
        if result.get("identifier") != identifier or result["uri"] in matches:
            continue
        accession = archivesspace_get(result["uri"]).json()
        if "error" not in accession and accession_identifier(accession) == identifier:
            matches[accession["uri"]] = accession

    modified_since = int(time.time()) - recent_seconds
    page = 1
    while True:
        response = archivesspace_get(
            f"/repositories/{repository_id}/accessions",
            params={"page": page, "page_size": 250, "modified_since": modified_since},
        )
        response.raise_for_status()
        listing = response.json()
        for accession in listing["results"]:
            if accession_identifier(accession) == identifier:
                matches.setdefault(accession["uri"], accession)
        if page >= listing.get("last_page", 1):
            break
        page += 1

    if len(matches) < 1:
        raise ValueError(f"❌ ACCESSION NOT FOUND: {identifier}")
    if len(matches) > 1:
        raise ValueError(
            f"❌ MULTIPLE ACCESSIONS FOUND: {identifier} ({', '.join(sorted(matches))})"
        )
    logger.debug(f"🐞 ACCESSION FOUND: {identifier}")
    return next(iter(matches.values()))


def find_digital_object_uri(digital_object_id: str) -> str | None:
    """Return the URI of the digital_object whose digital_object_id is
    `digital_object_id`, or None if there is none."""
    repository_id = config("ARCHIVESSPACE_REPOSITORY_ID", default="2")
    response = archivesspace_get(
        f"/repositories/{repository_id}/find_by_id/digital_objects",
        params={"digital_object_id[]": digital_object_id},
    )
    response.raise_for_status()
    refs = [match["ref"] for match in response.json()["digital_objects"]]
    if len(refs) > 1:
        raise ValueError(
            f"❌ MULTIPLE DIGITAL OBJECTS FOUND: {digital_object_id} ({', '.join(refs)})"
        )
    return refs[0] if refs else None


def create_digital_object_record(digital_object: dict) -> str:
    """Create `digital_object` exactly as given and return its URI.

    Unlike create_digital_object(), this derives nothing and links the new
    record to nothing: the caller supplies digital_object_id, title, and
    every other field, and links it where it belongs (for example with
    link_digital_object_to_accession()).
    """
    repository_id = config("ARCHIVESSPACE_REPOSITORY_ID", default="2")
    response = archivesspace_post(
        f"/repositories/{repository_id}/digital_objects", digital_object
    )
    body = response.json()
    if "error" in body:
        raise RuntimeError(
            f"❌ DIGITAL OBJECT NOT CREATED: {digital_object.get('digital_object_id')}: {body['error']}"
        )
    response.raise_for_status()
    logger.info(
        f"✳️ DIGITAL OBJECT CREATED: [{digital_object.get('title')}]({str(config('ARCHIVESSPACE_STAFF_URL')).rstrip('/')}/resolve/readonly?uri={body['uri']})"
    )
    return body["uri"]


def link_digital_object_to_accession(accession_uri: str, digital_object_uri: str) -> bool:
    """Add a digital_object instance for `digital_object_uri` to the
    accession, unless it already has one, and return whether it added one.

    Fetches the accession itself, so the save carries its current
    lock_version.
    """
    accession = archivesspace_get(accession_uri).json()
    instances = accession.setdefault("instances", [])
    if any(
        instance.get("digital_object", {}).get("ref") == digital_object_uri
        for instance in instances
    ):
        return False
    instances.append(
        {"instance_type": "digital_object", "digital_object": {"ref": digital_object_uri}}
    )
    response = archivesspace_post(accession_uri, accession)
    body = response.json()
    if "error" in body:
        raise RuntimeError(
            f"❌ ACCESSION NOT UPDATED: {accession_uri}: {body['error']}"
        )
    response.raise_for_status()
    logger.debug(f"☑️  ACCESSION LINKED TO DIGITAL OBJECT: {accession_uri}")
    return True

def enrich_ancestors(archival_object: dict) -> dict:
    """Resolve each ancestor's own linked_agents and subjects inline.

    find_archival_object()'s `resolve[]=ancestors` only resolves one level
    deep: each ancestor gets its own base fields (title, id_0,
    display_string, etc.) but not its own linked_agents or subjects.
    ArchivesSpace's resolve[] has no nested/chained syntax for pulling those
    in via a single request, so getting them requires one additional GET
    per ancestor.

    Returns a new dict; does not mutate `archival_object`.
    """
    archival_object = copy.deepcopy(archival_object)
    for ancestor in archival_object.get("ancestors", []):
        ancestor["_resolved"] = archivesspace_get(
            ancestor["ref"] + "?resolve[]=linked_agents&resolve[]=subjects"
        ).json()
    return archival_object


@ensure_s3_connection
def get_s3_resource_archival_object_paths(
    resource_id: str, bucket: str = "", path_prefix: str = ""
):
    """
    Get a list of S3 paths for archival objects under a given resource prefix.

    Args:
        resource_id (str): The ArchivesSpace identifier for the resource.
        bucket (str, optional): S3 bucket name. If empty, uses config("S3_BUCKET").
        path_prefix (str, optional): Prefix for S3 paths. If empty, uses config("COMMON_PATH_PREFIX").

    Returns:
        list: A list of S3 paths for archival objects.
    """
    if not bucket:
        bucket = config("S3_BUCKET")
    if not path_prefix:
        path_prefix = config("COMMON_PATH_PREFIX")
    assert s3_client is not None, "🐞 s3_client cannot be None"
    paginator = s3_client.get_paginator("list_objects_v2")
    archival_object_prefixes = []
    for result in paginator.paginate(
        Bucket=bucket,
        Delimiter="/",
        Prefix=f"{path_prefix}/{resource_id}/",
    ):
        for prefix in result.get("CommonPrefixes"):
            # store collection_id/component_id/
            archival_object_prefixes.append(prefix.get("Prefix"))
    return archival_object_prefixes


def validate_metadata_identifier(
    identifier: str,
    target: str = "",
    repository_id: str = "",
    bucket: str = "",
    path_prefix: str = "",
):
    """
    Validates a metadata identifier to determine if it represents a resource
    or archival object, and classifies associated archival objects by their existence
    in ArchivesSpace.

    The function operates in two modes based on the `target` parameter:

    **Metadata mode (target="metadata"):**
    - First checks if identifier matches a resource (`id_0`) in ArchivesSpace
    - If it's a resource: retrieves all published archival objects from S3 and validates each
    - If not a resource: treats identifier as an archival object and validates it directly

    **Other modes (target != "metadata"):**
    - Treats identifier as an archival object and validates it directly
    - Sets identifier_level to "archival_object"

    Validation is performed by attempting to find each archival object in ArchivesSpace.
    Objects that exist are classified as "eligible", those that don't are "ineligible".

    Args:
        identifier (str): The identifier to parse - either a resource ID or archival object component ID.
        target (str, optional): The workflow target. If "metadata", enables resource lookup.
            Defaults to "".
        repository_id (str, optional): ArchivesSpace repository ID. If empty, uses
            config("ARCHIVESSPACE_REPOSITORY_ID", default="2").
        bucket (str, optional): S3 bucket name for resource lookup. If empty, uses
            config("S3_BUCKET").
        path_prefix (str, optional): S3 path prefix for resource lookup. If empty, uses
            config("COMMON_PATH_PREFIX").

    Returns:
        dict: A dictionary containing:
            - "identifier_level" (str): Either "resource" or "archival_object".
            - "eligible_archival_objects" (dict): Component IDs mapped to full archival object data
              for objects that exist in ArchivesSpace.
            - "ineligible_archival_objects" (list[dict]): {"component_id", "detail"} for
              archival objects that don't exist (or aren't uniquely identified) in
              ArchivesSpace -- "detail" carries find_archival_object()'s actual reason.

    Note:
        - Uses Caltech Archives policy: only `id_0` field is used for resource identifiers
        - For resources, only published archival objects (those present in S3) are checked
        - Validation failures (archival objects not found) are caught and handled gracefully

    Example:
        >>> validate_metadata_identifier("CollectionID", target="metadata")
        {
            "identifier_level": "resource",
            "eligible_archival_objects": {"ComponentID_1": {...archival_object_data...}, "ComponentID_2": {...}},
            "ineligible_archival_objects": [
                {"component_id": "ComponentID_3", "detail": "❌ ARCHIVAL OBJECT NOT FOUND: ComponentID_3"}
            ]
        }

        >>> validate_metadata_identifier("ComponentID_1", target="files")
        {
            "identifier_level": "archival_object",
            "eligible_archival_objects": {"ComponentID_1": {...archival_object_data...}},
            "ineligible_archival_objects": []
        }
    """
    if repository_id == "":
        repository_id = str(config("ARCHIVESSPACE_REPOSITORY_ID", default="2"))

    eligible_archival_objects = {}
    ineligible_archival_objects = []

    def classify_archival_object_eligibility(component_id: str) -> dict:
        try:
            archival_object = find_archival_object(component_id)
            eligible_archival_objects[component_id] = archival_object
        except ValueError as exception:
            ineligible_archival_objects.append(
                {"component_id": component_id, "detail": str(exception)}
            )
        return {
            "eligible_archival_objects": eligible_archival_objects,
            "ineligible_archival_objects": ineligible_archival_objects,
        }

    if target == "metadata":
        # the Update Metadata workflow accepts identifiers for either resources or archival objects
        find_resources_identifier_response = archivesspace_get(
            f'/repositories/{repository_id}/find_by_id/resources?identifier[]=["{identifier}"]',
        )
        find_archival_object_component_id_response = archivesspace_get(
            f"/repositories/{repository_id}/find_by_id/archival_objects?component_id[]={identifier}"
        )
        if (
            len(find_resources_identifier_response.json()["resources"]) == 1
            and len(
                find_archival_object_component_id_response.json()["archival_objects"]
            )
            < 1
        ):
            # 👋 WE HAVE A RESOURCE
            identifier_level = "resource"
            # get the *PUBLISHED* archival objects under this resource from S3 (anything in S3 is published)
            component_identifiers = [
                p.split("/")[-2]
                for p in get_s3_resource_archival_object_paths(
                    identifier, bucket, path_prefix
                )
            ]
            for component_id in component_identifiers:
                classify_archival_object_eligibility(component_id)
        else:
            # 👋 WE HAVE AN ARCHIVAL OBJECT
            identifier_level = "archival_object"
            classify_archival_object_eligibility(identifier)
    else:
        # 👋 WE HAVE AN ARCHIVAL OBJECT
        # the Update Publication and Update Files workflows only accept identifiers for archival objects
        identifier_level = "archival_object"
        classify_archival_object_eligibility(identifier)
    return {
        "identifier_level": identifier_level,
        "eligible_archival_objects": eligible_archival_objects,
        "ineligible_archival_objects": ineligible_archival_objects,
    }


def validate_setting(key: str, kind: str = "string", required: bool = True) -> dict:
    """Validate that a settings.ini variable is set and, if set, usable."""
    value = str(config(key, default="")).strip()
    result = {"key": key, "kind": kind}

    if not value:
        result["status"] = "missing" if required else "not_set"
        if required:
            result["detail"] = f"{key} is not set"
        return result

    if kind == "int":
        try:
            int(value)
        except ValueError:
            result["status"] = "invalid"
            result["detail"] = f"{value} is not a valid integer"
        else:
            result["status"] = "ok"
    elif kind == "csv":
        try:
            Csv()(value)
        except ValueError as exception:
            result["status"] = "invalid"
            result["detail"] = f"{value} is not a valid comma-separated list: {exception}"
        else:
            result["status"] = "ok"
    elif kind == "executable":
        resolved = shutil.which(value) if os.sep not in value else value
        if resolved is None or not Path(resolved).exists():
            result["status"] = "invalid"
            result["detail"] = f"{value} not found"
        elif not os.access(resolved, os.X_OK):
            result["status"] = "invalid"
            result["detail"] = f"{value} exists but is not executable"
        else:
            result["status"] = "ok"
    elif kind == "directory":
        if not Path(value).expanduser().is_dir():
            result["status"] = "invalid"
            result["detail"] = f"{value} does not exist or is not a directory"
        else:
            result["status"] = "ok"
    elif kind == "url":
        url = value if urlparse(value).scheme else f"https://{value}"
        try:
            response = requests.head(url, timeout=5, allow_redirects=True)
            if response.status_code >= 400:
                response = requests.get(url, timeout=5, stream=True)
            if response.status_code >= 400:
                result["status"] = "invalid"
                result["detail"] = f"{url} returned HTTP {response.status_code}"
            else:
                result["status"] = "ok"
        except requests.RequestException as exception:
            result["status"] = "invalid"
            result["detail"] = f"{url} unreachable: {exception}"
    else:
        result["status"] = "ok"
    return result


def validate_settings(spec: list) -> dict:
    """Validate a list of {"key", "kind", "required"} settings.ini specs."""
    results = [validate_setting(**item) for item in spec]
    return {
        "results": results,
        "missing": [result for result in results if result["status"] == "missing"],
        "invalid": [result for result in results if result["status"] == "invalid"],
    }


def validate_source_path(volume_name: str):
    source_path = Path(config("SOURCE_MOUNT_PARENT")).joinpath(
        volume_name, config("RELATIVE_SOURCE_DIRECTORY")
    )
    if not source_path.resolve().exists():
        raise FileNotFoundError(f"❌ SOURCE PATH '{source_path}' DOES NOT EXIST.")
    return source_path


def delete_files_to_remove(parent_path: Path):
    """Delete any files in the parent path that are listed in FILES_TO_REMOVE."""
    for f in parent_path.glob("**/*"):
        if f.is_file() and f.name in (
            config("FILES_TO_REMOVE", default=None, cast=Csv()) or []
        ):
            f.unlink()
    return


def inspect_entry_directory(
    entry: Path, nested_directories: list, empty_directories: list
) -> tuple:
    if any(child.is_dir() for child in entry.iterdir()):
        nested_directories.append(entry)
    if not any(child.is_file() for child in entry.iterdir()):
        empty_directories.append(entry)
    return nested_directories, empty_directories


def validate_digital_files(context: str) -> dict:
    """
    Validate the contents of a source directory and metadata for archival objects.

    This function performs validation based on the specified `target` type and `context`.
    It connects to the ArchivesSpace API to validate archival objects and inspects
    the directory structure and files in the source path for compliance with expected
    criteria.

    Args:
        context (str): The context for validation. For "metadata", this is the identifier
            for an archival object or resource. For "publication" or "files", this is the
            name of the source volume to validate.

    Returns:
        dict: A dictionary containing the results of the validation. Keys include:
            - "source_path" (Path): The resolved source path.
            - "eligible_archival_objects" (dict): Component IDs mapped to full archival object data
              for objects that passed validation.
            - "ineligible_archival_objects" (list[dict]): {"component_id", "detail"} for
              archival objects that failed validation -- "detail" carries the reason.
            - "nested_directories" (list): A list of directories containing subdirectories.
            - "empty_directories" (list): A list of directories that are empty.
            - "file_count" (int): The total number of files in the source path and its
              subdirectories.

    Raises:
        FileNotFoundError: If the source path does not exist.
        ValueError: If an archival object is not found or multiple objects are found
            for a given identifier.
        Exception: For unexpected errors during validation.

    Notes:
        - For "metadata", the function currently uses `find_archival_object()` to validate
          archival objects and checks S3 bucket prefixes for resources.
        - For "publication" or "files", the function validates the directory structure,
          removes unwanted files listed in `FILES_TO_REMOVE`, and ensures directories
          do not contain subdirectories.

    Example:
        >>> validate("files", "source_volume_name")
        {
            "source_path": PosixPath("/path/to/source"),
            "eligible_archival_objects": {"obj1": {...archival_object_data...}, "obj2": {...}},
            "ineligible_archival_objects": [
                {"component_id": "obj3", "detail": "❌ ARCHIVAL OBJECT NOT FOUND: obj3"}
            ],
            "nested_directories": [PosixPath("/path/to/source/nested_dir")],
            "empty_directories": [PosixPath("/path/to/source/empty_dir")],
            "file_count": 42,
        }
    """
    logger.debug(f"🐞 CONTEXT: {context}")

    source_path = validate_source_path(context)

    eligible_archival_objects = {}
    ineligible_archival_objects = []
    nested_directories = []
    empty_directories = []
    file_count = 0  ## TBD store a list of files instead of only a count?
    logger.debug(f"🐞 SOURCE_PATH: {source_path}")
    delete_files_to_remove(source_path)
    ## iterate over the first level of entries in the source directory
    for entry in source_path.iterdir():
        ## validate the entry (file or directory)
        validated_metadata_identifier = validate_metadata_identifier(entry.stem)
        if validated_metadata_identifier is not None:
            eligible_archival_objects.update(
                validated_metadata_identifier.get("eligible_archival_objects", {})
            )
            ineligible_archival_objects.extend(
                validated_metadata_identifier.get("ineligible_archival_objects", [])
            )
        ## count files in the root directory
        if entry.is_file():
            file_count += 1
        ## ensure directories do not contain subdirectories
        if entry.is_dir():
            inspection_nested, inspection_empty = inspect_entry_directory(
                entry, nested_directories, empty_directories
            )
            nested_directories.extend(inspection_nested)
            empty_directories.extend(inspection_empty)
            ## count files in the child directory
            for child in entry.iterdir():
                if child.is_file():
                    file_count += 1
    return {
        "source_path": source_path,
        "eligible_archival_objects": eligible_archival_objects,
        "ineligible_archival_objects": ineligible_archival_objects,
        "nested_directories": nested_directories,
        "empty_directories": empty_directories,
        "file_count": file_count,
    }
