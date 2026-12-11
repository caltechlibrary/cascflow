import pytest

from cascflow import cascflow as cascflow_module


class FakeResponse:
    def __init__(self, data):
        self._data = data

    def json(self):
        return self._data

    def raise_for_status(self):
        pass


def test_enrich_ancestors_resolves_each_ancestors_own_linked_agents_and_subjects(
    monkeypatch,
):
    archival_object = {
        "ancestors": [
            {"ref": "/repositories/2/resources/1", "level": "collection"},
            {"ref": "/repositories/2/archival_objects/2", "level": "series"},
        ]
    }
    responses = {
        "/repositories/2/resources/1": {
            "title": "Collection Title",
            "linked_agents": [{"_resolved": {"name": "Someone"}}],
        },
        "/repositories/2/archival_objects/2": {
            "title": "Series Title",
            "subjects": [{"_resolved": {"term": "Something"}}],
        },
    }

    def fake_archivesspace_get(uri, params=None):
        base_uri, _, query = uri.partition("?")
        assert query == "resolve[]=linked_agents&resolve[]=subjects"
        return FakeResponse(responses[base_uri])

    monkeypatch.setattr(cascflow_module, "archivesspace_get", fake_archivesspace_get)

    result = cascflow_module.enrich_ancestors(archival_object)

    assert result["ancestors"][0]["_resolved"]["title"] == "Collection Title"
    assert (
        result["ancestors"][0]["_resolved"]["linked_agents"][0]["_resolved"]["name"]
        == "Someone"
    )
    assert result["ancestors"][1]["_resolved"]["title"] == "Series Title"
    assert (
        result["ancestors"][1]["_resolved"]["subjects"][0]["_resolved"]["term"]
        == "Something"
    )


def test_enrich_ancestors_does_not_mutate_the_input(monkeypatch):
    archival_object = {"ancestors": [{"ref": "/repositories/2/resources/1"}]}
    monkeypatch.setattr(
        cascflow_module,
        "archivesspace_get",
        lambda uri, params=None: FakeResponse({"title": "Collection Title"}),
    )

    cascflow_module.enrich_ancestors(archival_object)

    assert "_resolved" not in archival_object["ancestors"][0]


def test_enrich_ancestors_handles_no_ancestors_key():
    archival_object = {"component_id": "aspace_1"}

    result = cascflow_module.enrich_ancestors(archival_object)

    assert result == {"component_id": "aspace_1"}


def test_validate_metadata_identifier_carries_not_found_detail(monkeypatch):
    monkeypatch.setattr(
        cascflow_module,
        "archivesspace_get",
        lambda uri, params=None: FakeResponse({"archival_objects": []}),
    )

    result = cascflow_module.validate_metadata_identifier("missing_1")

    assert result["eligible_archival_objects"] == {}
    assert result["ineligible_archival_objects"] == [
        {
            "component_id": "missing_1",
            "detail": "❌ ARCHIVAL OBJECT NOT FOUND: missing_1",
        }
    ]


def test_validate_metadata_identifier_carries_multiple_found_detail_with_refs(
    monkeypatch,
):
    monkeypatch.setattr(
        cascflow_module,
        "archivesspace_get",
        lambda uri, params=None: FakeResponse(
            {
                "archival_objects": [
                    {"ref": "/repositories/2/archival_objects/1"},
                    {"ref": "/repositories/2/archival_objects/2"},
                ]
            }
        ),
    )

    result = cascflow_module.validate_metadata_identifier("dup_1")

    assert result["eligible_archival_objects"] == {}
    assert result["ineligible_archival_objects"] == [
        {
            "component_id": "dup_1",
            "detail": (
                "❌ MULTIPLE ARCHIVAL OBJECTS FOUND: dup_1 "
                "(/repositories/2/archival_objects/1, "
                "/repositories/2/archival_objects/2)"
            ),
        }
    ]


def test_save_digital_object_file_versions_refetches_instead_of_trusting_resolved(
    monkeypatch,
):
    # archival_object's embedded digital_object["_resolved"] snapshot can go
    # stale by the time this runs (e.g. an intervening archival_object save
    # can bump the linked digital_object's lock_version), which 409s the
    # update if we trust it instead of re-fetching. Deliberately no
    # "_resolved" key here at all, to prove it's not read.
    archival_object = {
        "title": "A Title",
        "external_ark_url": "https://n2t.net/ark:99999/b3xq7z",
        "instances": [
            {
                "instance_type": "digital_object",
                "digital_object": {"ref": "/repositories/2/digital_objects/1"},
            }
        ],
    }
    current_digital_object = {
        "uri": "/repositories/2/digital_objects/1",
        "lock_version": 5,
        "file_versions": [{"file_uri": "http://example.com/existing.tif"}],
    }
    get_calls = []
    post_calls = []

    def fake_archivesspace_get(uri, params=None):
        get_calls.append(uri)
        return FakeResponse(current_digital_object)

    def fake_archivesspace_post(uri, obj):
        post_calls.append((uri, obj))
        return FakeResponse(obj)

    monkeypatch.setattr(cascflow_module, "archivesspace_get", fake_archivesspace_get)
    monkeypatch.setattr(cascflow_module, "archivesspace_post", fake_archivesspace_post)

    cascflow_module.save_digital_object_file_versions(
        archival_object, [{"file_uri": "http://example.com/new.tif"}]
    )

    assert get_calls == ["/repositories/2/digital_objects/1"]
    assert len(post_calls) == 1
    posted_uri, posted_digital_object = post_calls[0]
    assert posted_uri == "/repositories/2/digital_objects/1"
    assert posted_digital_object["lock_version"] == 5
    assert posted_digital_object["title"] == "A Title"
    assert posted_digital_object["digital_object_id"] == "ark:99999/b3xq7z"
    assert {fv["file_uri"] for fv in posted_digital_object["file_versions"]} == {
        "http://example.com/new.tif",
        "http://example.com/existing.tif",
    }


def test_save_digital_object_file_versions_reorders_into_canonical_use_statement_order(
    monkeypatch,
):
    # Reproduces the reported bug: Distillery runs after Alchemist has
    # already published web-access file_versions, and its own preservation
    # entries must land after the last Web-Access entry, not wherever
    # dict-merge order happens to put them.
    archival_object = {
        "title": "A Title",
        "external_ark_url": "https://n2t.net/ark:99999/b3xq7z",
        "instances": [
            {
                "instance_type": "digital_object",
                "digital_object": {"ref": "/repositories/2/digital_objects/1"},
            }
        ],
    }
    current_digital_object = {
        "uri": "/repositories/2/digital_objects/1",
        "file_versions": [
            {
                "file_uri": "http://example.com/ark:99999/b3xq7z/thumb.jpg",
                "use_statement": "image-thumbnail",
            },
            {
                "file_uri": "https://n2t.net/ark:99999/b3xq7z",
                "use_statement": "Persistent-URL",
            },
            {
                "file_uri": "http://example.com/ark:99999/b3xq7z",
                "use_statement": "Web-Access",
            },
        ],
    }
    monkeypatch.setattr(
        cascflow_module,
        "archivesspace_get",
        lambda uri, params=None: FakeResponse(current_digital_object),
    )
    monkeypatch.setattr(
        cascflow_module, "archivesspace_post", lambda uri, obj: FakeResponse(obj)
    )

    cascflow_module.save_digital_object_file_versions(
        archival_object,
        [
            {
                "file_uri": "https://vault.example.edu/b3x/q7z/b3xq7z/",
                "use_statement": "OCFL-Object-Root",
            },
            {
                "file_uri": "s3://preservation/b3x/q7z/b3xq7z/inventory.json",
                "use_statement": "OCFL-Object-Inventory",
            },
        ],
    )

    assert [fv["use_statement"] for fv in current_digital_object["file_versions"]] == [
        "image-thumbnail",
        "Persistent-URL",
        "Web-Access",
        "OCFL-Object-Root",
        "OCFL-Object-Inventory",
    ]


@pytest.mark.parametrize(
    ("existing", "publish", "expected"),
    [
        # Without `publish`, the digital object keeps its own setting: a new,
        # unpublished one stays unpublished, and a published one stays
        # published.
        (False, None, False),
        (True, None, True),
        ("absent", None, "absent"),
        # A caller that publishes, such as Alchemist, says so.
        (False, True, True),
        (True, False, False),
        ("absent", True, True),
    ],
)
def test_save_digital_object_file_versions_sets_publish_only_when_asked(
    monkeypatch, existing, publish, expected
):
    archival_object = {
        "title": "A Title",
        "external_ark_url": "https://n2t.net/ark:99999/b3xq7z",
        "instances": [
            {
                "instance_type": "digital_object",
                "digital_object": {"ref": "/repositories/2/digital_objects/1"},
            }
        ],
    }
    current_digital_object = {
        "uri": "/repositories/2/digital_objects/1",
        "file_versions": [],
    }
    if existing != "absent":
        current_digital_object["publish"] = existing
    posted = []
    monkeypatch.setattr(
        cascflow_module,
        "archivesspace_get",
        lambda uri, params=None: FakeResponse(current_digital_object),
    )
    monkeypatch.setattr(
        cascflow_module,
        "archivesspace_post",
        lambda uri, obj: posted.append(obj) or FakeResponse(obj),
    )

    file_versions = [{"file_uri": "https://vault.example.edu/b3x/q7z/b3xq7z/"}]
    if publish is None:
        cascflow_module.save_digital_object_file_versions(
            archival_object, file_versions
        )
    else:
        cascflow_module.save_digital_object_file_versions(
            archival_object, file_versions, publish=publish
        )

    assert len(posted) == 1
    if expected == "absent":
        assert "publish" not in posted[0]
    else:
        assert posted[0]["publish"] is expected


def test_save_digital_object_file_versions_leaves_another_pipelines_entries_published(
    monkeypatch,
):
    # Distillery runs after Alchemist and passes only its OCFL-Object-Root.
    # Alchemist's published, representative thumbnail and web-access entries
    # are not Distillery's to retire, so they must come through untouched.
    archival_object = {
        "title": "A Title",
        "external_ark_url": "https://n2t.net/ark:99999/b3xq7z",
        "instances": [
            {
                "instance_type": "digital_object",
                "digital_object": {"ref": "/repositories/2/digital_objects/1"},
            }
        ],
    }
    alchemist_file_versions = [
        {
            "file_uri": "https://digital.example.edu/ark:99999/b3xq7z/thumbnail.webp",
            "use_statement": "image-thumbnail",
            "publish": True,
            "is_representative": True,
            "xlink_show_attribute": "embed",
        },
        {
            "file_uri": "https://n2t.net/ark:99999/b3xq7z",
            "use_statement": "Persistent-URL",
            "publish": True,
        },
        {
            "file_uri": "https://digital.example.edu/ark:99999/b3xq7z",
            "use_statement": "Web-Access",
            "publish": False,
        },
    ]
    current_digital_object = {
        "uri": "/repositories/2/digital_objects/1",
        "file_versions": [dict(fv) for fv in alchemist_file_versions],
    }
    monkeypatch.setattr(
        cascflow_module,
        "archivesspace_get",
        lambda uri, params=None: FakeResponse(current_digital_object),
    )
    monkeypatch.setattr(
        cascflow_module, "archivesspace_post", lambda uri, obj: FakeResponse(obj)
    )

    ocfl_object_root = {
        "file_uri": "https://vault.example.edu/b3x/q7z/b3xq7z/",
        "use_statement": "OCFL-Object-Root",
        "publish": False,
    }
    cascflow_module.save_digital_object_file_versions(
        archival_object, [ocfl_object_root]
    )

    assert current_digital_object["file_versions"] == [
        *alchemist_file_versions,
        ocfl_object_root,
    ]


def test_save_digital_object_file_versions_retires_entries_without_canonical_use_statement(
    monkeypatch,
):
    # Hand-entered links (a YouTube URL, a share-drive path) have no
    # canonical use_statement and so no owning pipeline; any caller retires
    # them, while a canonical entry the caller doesn't write is left alone.
    archival_object = {
        "title": "A Title",
        "external_ark_url": "https://n2t.net/ark:99999/b3xq7z",
        "instances": [
            {
                "instance_type": "digital_object",
                "digital_object": {"ref": "/repositories/2/digital_objects/1"},
            }
        ],
    }
    current_digital_object = {
        "uri": "/repositories/2/digital_objects/1",
        "file_versions": [
            {
                "file_uri": "https://www.youtube.com/watch?v=example",
                "publish": True,
                "is_representative": True,
            },
            {
                "file_uri": "https://example.org/details/example",
                "use_statement": "Access copy",
                "publish": True,
            },
            {
                "file_uri": "https://vault.example.edu/b3x/q7z/b3xq7z/",
                "use_statement": "OCFL-Object-Root",
                "publish": False,
            },
        ],
    }
    monkeypatch.setattr(
        cascflow_module,
        "archivesspace_get",
        lambda uri, params=None: FakeResponse(current_digital_object),
    )
    monkeypatch.setattr(
        cascflow_module, "archivesspace_post", lambda uri, obj: FakeResponse(obj)
    )

    cascflow_module.save_digital_object_file_versions(
        archival_object,
        [
            {
                "file_uri": "https://digital.example.edu/ark:99999/b3xq7z/thumbnail.webp",
                "use_statement": "image-thumbnail",
                "publish": True,
                "is_representative": True,
            },
        ],
    )

    by_uri = {
        fv["file_uri"]: fv for fv in current_digital_object["file_versions"]
    }
    for legacy_uri in (
        "https://www.youtube.com/watch?v=example",
        "https://example.org/details/example",
    ):
        assert by_uri[legacy_uri]["publish"] is False
        assert by_uri[legacy_uri]["is_representative"] is False
    assert by_uri["https://vault.example.edu/b3x/q7z/b3xq7z/"] == {
        "file_uri": "https://vault.example.edu/b3x/q7z/b3xq7z/",
        "use_statement": "OCFL-Object-Root",
        "publish": False,
    }


def test_save_digital_object_file_versions_relabels_legacy_web_access_as_url_redirected(
    monkeypatch,
):
    # A legacy (pre-ARK) Web-Access/image-thumbnail entry being superseded by
    # a new ARK-based one predates this object's ARK migration -- it should
    # be relabeled URL-Redirected so it reads as a retired redirect target,
    # not clutter among current entries.
    archival_object = {
        "title": "A Title",
        "external_ark_url": "https://n2t.net/ark:99999/b3xq7z",
        "instances": [
            {
                "instance_type": "digital_object",
                "digital_object": {"ref": "/repositories/2/digital_objects/1"},
            }
        ],
    }
    current_digital_object = {
        "uri": "/repositories/2/digital_objects/1",
        "file_versions": [
            {
                "file_uri": "https://digital.archives.caltech.edu/collections/collection_1/aspace_1",
                "use_statement": "Web-Access",
            },
            {
                "file_uri": "https://img.archives.caltech.edu/iiif/2/collections/collection_1/aspace_1/full/200,/0/default.webp",
                "use_statement": "image-thumbnail",
            },
        ],
    }
    monkeypatch.setattr(
        cascflow_module,
        "archivesspace_get",
        lambda uri, params=None: FakeResponse(current_digital_object),
    )
    monkeypatch.setattr(
        cascflow_module, "archivesspace_post", lambda uri, obj: FakeResponse(obj)
    )

    cascflow_module.save_digital_object_file_versions(
        archival_object,
        [
            {
                "file_uri": "https://digital.archives.caltech.edu/ark:99999/b3xq7z",
                "use_statement": "Web-Access",
            },
            {
                "file_uri": "https://img.archives.caltech.edu/iiif/2/ark:99999/b3xq7z/0001/full/200,/0/default.webp",
                "use_statement": "image-thumbnail",
            },
        ],
    )

    by_uri = {
        fv["file_uri"]: fv for fv in current_digital_object["file_versions"]
    }
    legacy_web_access = by_uri[
        "https://digital.archives.caltech.edu/collections/collection_1/aspace_1"
    ]
    legacy_thumbnail = by_uri[
        "https://img.archives.caltech.edu/iiif/2/collections/collection_1/aspace_1/full/200,/0/default.webp"
    ]
    assert legacy_web_access["use_statement"] == "URL-Redirected"
    assert legacy_web_access["publish"] is False
    assert legacy_thumbnail["use_statement"] == "URL-Redirected"
    assert legacy_thumbnail["publish"] is False
    assert legacy_thumbnail["is_representative"] is False


def test_save_digital_object_file_versions_does_not_relabel_same_ark_entry(
    monkeypatch,
):
    # An ARK-based image-thumbnail merely superseded by a newer ARK-based one
    # (e.g. ptifs re-sequenced) is demoted but NOT relabeled -- it's not a
    # legacy pre-migration entry, just an ordinary derivative refresh.
    archival_object = {
        "title": "A Title",
        "external_ark_url": "https://n2t.net/ark:99999/b3xq7z",
        "instances": [
            {
                "instance_type": "digital_object",
                "digital_object": {"ref": "/repositories/2/digital_objects/1"},
            }
        ],
    }
    current_digital_object = {
        "uri": "/repositories/2/digital_objects/1",
        "file_versions": [
            {
                "file_uri": "https://img.archives.caltech.edu/iiif/2/ark:99999/b3xq7z/0001/full/200,/0/default.webp",
                "use_statement": "image-thumbnail",
            },
        ],
    }
    monkeypatch.setattr(
        cascflow_module,
        "archivesspace_get",
        lambda uri, params=None: FakeResponse(current_digital_object),
    )
    monkeypatch.setattr(
        cascflow_module, "archivesspace_post", lambda uri, obj: FakeResponse(obj)
    )

    cascflow_module.save_digital_object_file_versions(
        archival_object,
        [
            {
                "file_uri": "https://img.archives.caltech.edu/iiif/2/ark:99999/b3xq7z/0002/full/200,/0/default.webp",
                "use_statement": "image-thumbnail",
            },
        ],
    )

    by_uri = {
        fv["file_uri"]: fv for fv in current_digital_object["file_versions"]
    }
    superseded = by_uri[
        "https://img.archives.caltech.edu/iiif/2/ark:99999/b3xq7z/0001/full/200,/0/default.webp"
    ]
    assert superseded["use_statement"] == "image-thumbnail"
    assert superseded["publish"] is False


def test_save_digital_object_file_versions_never_relabels_persistent_url_or_ocfl(
    monkeypatch,
):
    archival_object = {
        "title": "A Title",
        "external_ark_url": "https://n2t.net/ark:99999/b3xq7z",
        "instances": [
            {
                "instance_type": "digital_object",
                "digital_object": {"ref": "/repositories/2/digital_objects/1"},
            }
        ],
    }
    current_digital_object = {
        "uri": "/repositories/2/digital_objects/1",
        "file_versions": [
            {
                "file_uri": "https://n2t.net/ark:11111/old-stale",
                "use_statement": "Persistent-URL",
            },
            {
                "file_uri": "file:///nas/path/old-inventory.json",
                "use_statement": "OCFL-Object-Inventory",
            },
        ],
    }
    monkeypatch.setattr(
        cascflow_module,
        "archivesspace_get",
        lambda uri, params=None: FakeResponse(current_digital_object),
    )
    monkeypatch.setattr(
        cascflow_module, "archivesspace_post", lambda uri, obj: FakeResponse(obj)
    )

    cascflow_module.save_digital_object_file_versions(
        archival_object,
        [
            {
                "file_uri": "file:///nas/path/new-inventory.json",
                "use_statement": "OCFL-Object-Inventory",
            },
        ],
    )

    by_uri = {
        fv["file_uri"]: fv for fv in current_digital_object["file_versions"]
    }
    assert (
        by_uri["https://n2t.net/ark:11111/old-stale"]["use_statement"]
        == "Persistent-URL"
    )
    assert (
        by_uri["file:///nas/path/old-inventory.json"]["use_statement"]
        == "OCFL-Object-Inventory"
    )


def test_sort_file_versions_orders_by_canonical_use_statement():
    file_versions = [
        {"file_uri": "f", "use_statement": "URL-Redirected"},
        {"file_uri": "d", "use_statement": "OCFL-Object-Root"},
        {"file_uri": "e", "use_statement": "OCFL-Object-Inventory"},
        {"file_uri": "c", "use_statement": "Web-Access"},
        {"file_uri": "b", "use_statement": "Persistent-URL"},
        {"file_uri": "a", "use_statement": "image-thumbnail"},
    ]

    result = cascflow_module.sort_file_versions(file_versions)

    assert [fv["file_uri"] for fv in result] == ["a", "b", "c", "d", "e", "f"]


def test_sort_file_versions_puts_unrecognized_use_statement_last_and_stable():
    file_versions = [
        {"file_uri": "a", "use_statement": "Web-Access"},
        {"file_uri": "b", "use_statement": "some-legacy-value"},
        {"file_uri": "c"},
        {"file_uri": "d", "use_statement": "image-thumbnail"},
    ]

    result = cascflow_module.sort_file_versions(file_versions)

    assert [fv["file_uri"] for fv in result] == ["d", "a", "b", "c"]


def test_save_digital_object_file_versions_raises_without_external_ark_url(
    monkeypatch,
):
    archival_object = {
        "title": "A Title",
        "instances": [
            {
                "instance_type": "digital_object",
                "digital_object": {"ref": "/repositories/2/digital_objects/1"},
            }
        ],
    }
    monkeypatch.setattr(
        cascflow_module,
        "archivesspace_get",
        lambda uri, params=None: FakeResponse(
            {"uri": "/repositories/2/digital_objects/1", "file_versions": []}
        ),
    )

    with pytest.raises(ValueError, match="external_ark_url"):
        cascflow_module.save_digital_object_file_versions(
            archival_object, [{"file_uri": "http://example.com/new.tif"}]
        )


def test_ark_base_compact_name_strips_scheme_and_host():
    assert (
        cascflow_module.ark_base_compact_name("https://n2t.net/ark:99999/b3xq7z")
        == "ark:99999/b3xq7z"
    )


def test_digital_object_id_for_archival_object_returns_ark_base_compact_name():
    archival_object = {"external_ark_url": "https://n2t.net/ark:99999/b3xq7z"}

    assert (
        cascflow_module.digital_object_id_for_archival_object(archival_object)
        == "ark:99999/b3xq7z"
    )


def test_digital_object_id_for_archival_object_raises_when_missing():
    archival_object = {"component_id": "aspace_1"}

    with pytest.raises(ValueError, match="aspace_1"):
        cascflow_module.digital_object_id_for_archival_object(archival_object)


def test_create_digital_object_uses_ark_based_digital_object_id(monkeypatch):
    archival_object = {
        "uri": "/repositories/2/archival_objects/1",
        "component_id": "aspace_1",
        "title": "A Title",
        "external_ark_url": "https://n2t.net/ark:99999/b3xq7z",
        "instances": [],
    }
    post_calls = []

    def fake_archivesspace_post(uri, obj):
        post_calls.append((uri, obj))
        if uri == "/repositories/2/digital_objects":
            return FakeResponse(
                {"uri": "/repositories/2/digital_objects/1", "status": "Created"}
            )
        return FakeResponse(obj)

    monkeypatch.setattr(cascflow_module, "archivesspace_post", fake_archivesspace_post)
    monkeypatch.setattr(cascflow_module, "config", lambda key, **kwargs: "unused")
    monkeypatch.setattr(
        cascflow_module,
        "find_archival_object",
        lambda component_id: archival_object,
    )

    cascflow_module.create_digital_object(archival_object)

    digital_object_uri, posted_digital_object = post_calls[0]
    assert digital_object_uri == "/repositories/2/digital_objects"
    assert posted_digital_object["digital_object_id"] == "ark:99999/b3xq7z"


def test_create_digital_object_raises_without_external_ark_url(monkeypatch):
    archival_object = {
        "uri": "/repositories/2/archival_objects/1",
        "component_id": "aspace_1",
        "title": "A Title",
        "instances": [],
    }
    post_calls = []
    monkeypatch.setattr(
        cascflow_module,
        "archivesspace_post",
        lambda uri, obj: post_calls.append((uri, obj)),
    )

    with pytest.raises(ValueError, match="external_ark_url"):
        cascflow_module.create_digital_object(archival_object)

    assert post_calls == []


def test_s3_put_object_passes_body_and_content_type(monkeypatch):
    put_calls = []

    class FakeS3Client:
        def put_object(self, **kwargs):
            put_calls.append(kwargs)

    monkeypatch.setattr(cascflow_module, "s3_client", FakeS3Client())

    cascflow_module.s3_put_object(
        "my-bucket",
        "ark:77914/b3xq7z/inventory.json",
        body=b"{}",
        content_type="application/json",
    )

    assert put_calls == [
        {
            "Bucket": "my-bucket",
            "Key": "ark:77914/b3xq7z/inventory.json",
            "Body": b"{}",
            "ContentType": "application/json",
        }
    ]


def test_s3_put_object_omits_body_and_content_type_when_not_provided(monkeypatch):
    put_calls = []

    class FakeS3Client:
        def put_object(self, **kwargs):
            put_calls.append(kwargs)

    monkeypatch.setattr(cascflow_module, "s3_client", FakeS3Client())

    cascflow_module.s3_put_object("my-bucket", "some/key")

    assert put_calls == [{"Bucket": "my-bucket", "Key": "some/key"}]


def test_s3_put_object_passes_website_redirect_location(monkeypatch):
    put_calls = []

    class FakeS3Client:
        def put_object(self, **kwargs):
            put_calls.append(kwargs)

    monkeypatch.setattr(cascflow_module, "s3_client", FakeS3Client())

    cascflow_module.s3_put_object(
        "my-bucket",
        "collections/collection_1/aspace_1/index.html",
        website_redirect_location="https://resolver.example.edu/ark:77914/b3xq7z",
    )

    assert put_calls == [
        {
            "Bucket": "my-bucket",
            "Key": "collections/collection_1/aspace_1/index.html",
            "WebsiteRedirectLocation": "https://resolver.example.edu/ark:77914/b3xq7z",
        }
    ]


def test_s3_copy_object_copies_within_same_bucket(monkeypatch):
    copy_calls = []

    class FakeS3Client:
        def copy_object(self, **kwargs):
            copy_calls.append(kwargs)

    monkeypatch.setattr(cascflow_module, "s3_client", FakeS3Client())

    cascflow_module.s3_copy_object(
        "my-bucket", "collections/collection_1/aspace_1/0001.ptif", "ark:77914/b3xq7z/0001.ptif"
    )

    assert copy_calls == [
        {
            "Bucket": "my-bucket",
            "CopySource": {
                "Bucket": "my-bucket",
                "Key": "collections/collection_1/aspace_1/0001.ptif",
            },
            "Key": "ark:77914/b3xq7z/0001.ptif",
        }
    ]


def test_s3_list_object_keys_paginates(monkeypatch):
    class FakePaginator:
        def paginate(self, **kwargs):
            assert kwargs == {
                "Bucket": "my-bucket",
                "Prefix": "collections/collection_1/aspace_1/",
            }
            yield {"Contents": [{"Key": "collections/collection_1/aspace_1/0001.ptif"}]}
            yield {"Contents": [{"Key": "collections/collection_1/aspace_1/0002.ptif"}]}

    class FakeS3Client:
        def get_paginator(self, name):
            assert name == "list_objects_v2"
            return FakePaginator()

    monkeypatch.setattr(cascflow_module, "s3_client", FakeS3Client())

    keys = cascflow_module.s3_list_object_keys(
        "my-bucket", "collections/collection_1/aspace_1/"
    )

    assert keys == [
        "collections/collection_1/aspace_1/0001.ptif",
        "collections/collection_1/aspace_1/0002.ptif",
    ]


def test_invalidate_cloudfront_paths_creates_invalidation_and_waits(monkeypatch):
    monkeypatch.setattr(
        cascflow_module,
        "config",
        lambda key, **kwargs: {
            "AWS_ACCESS_KEY_ID": "key",
            "AWS_SECRET_ACCESS_KEY": "secret",
        }.get(key),
    )
    create_invalidation_calls = []
    wait_calls = []

    class FakeWaiter:
        def wait(self, **kwargs):
            wait_calls.append(kwargs)

    class FakeCloudFrontClient:
        def create_invalidation(self, **kwargs):
            create_invalidation_calls.append(kwargs)
            return {"Invalidation": {"Id": "INV123"}}

        def get_waiter(self, name):
            assert name == "invalidation_completed"
            return FakeWaiter()

    def fake_boto3_client(service, **kwargs):
        assert service == "cloudfront"
        return FakeCloudFrontClient()

    monkeypatch.setattr(cascflow_module.boto3, "client", fake_boto3_client)

    cascflow_module.invalidate_cloudfront_paths(
        "DIST123", paths=["/ark:77914/b3xq7z/*"], caller_reference="fixed-ref"
    )

    assert len(create_invalidation_calls) == 1
    call = create_invalidation_calls[0]
    assert call["DistributionId"] == "DIST123"
    assert call["InvalidationBatch"]["Paths"] == {
        "Quantity": 1,
        "Items": ["/ark:77914/b3xq7z/*"],
    }
    assert call["InvalidationBatch"]["CallerReference"] == "fixed-ref"
    assert wait_calls == [{"DistributionId": "DIST123", "Id": "INV123"}]


def test_invalidate_cloudfront_paths_defaults_to_wildcard_when_no_paths_given(
    monkeypatch,
):
    monkeypatch.setattr(cascflow_module, "config", lambda key, **kwargs: "unused")
    create_invalidation_calls = []

    class FakeWaiter:
        def wait(self, **kwargs):
            pass

    class FakeCloudFrontClient:
        def create_invalidation(self, **kwargs):
            create_invalidation_calls.append(kwargs)
            return {"Invalidation": {"Id": "INV123"}}

        def get_waiter(self, name):
            return FakeWaiter()

    monkeypatch.setattr(
        cascflow_module.boto3,
        "client",
        lambda service, **kwargs: FakeCloudFrontClient(),
    )

    cascflow_module.invalidate_cloudfront_paths("DIST123", caller_reference="fixed-ref")

    assert create_invalidation_calls[0]["InvalidationBatch"]["Paths"] == {
        "Quantity": 1,
        "Items": ["/*"],
    }


class FakePostResponse(FakeResponse):
    def __init__(self, data, status_code=200):
        super().__init__(data)
        self.status_code = status_code

    def raise_for_status(self):
        if self.status_code >= 400:
            raise RuntimeError(f"HTTP {self.status_code}")


def fake_accession_api(monkeypatch, search_results, records, recent):
    """Fake ArchivesSpace for find_accession(): search hits, each record by
    URI (a missing one returns an error, as for a deleted record), and the
    accessions listed as recently modified, in pages of two."""
    requests_made = []

    def fake_archivesspace_get(uri, params=None):
        requests_made.append((uri, params))
        if uri == "/repositories/2/search":
            return FakeResponse({"results": search_results})
        if uri == "/repositories/2/accessions":
            page = params["page"]
            pages = [recent[i : i + 2] for i in range(0, len(recent), 2)] or [[]]
            return FakeResponse({"results": pages[page - 1], "last_page": len(pages)})
        return FakeResponse(records.get(uri, {"error": "Accession not found"}))

    monkeypatch.setattr(cascflow_module, "archivesspace_get", fake_archivesspace_get)
    return requests_made


FIC_18 = {
    "uri": "/repositories/2/accessions/248",
    "id_0": "2023",
    "id_1": "00018",
    "id_2": "FIC",
    "title": "Found in collection",
}


def test_find_accession_finds_an_indexed_accession(monkeypatch):
    requests_made = fake_accession_api(
        monkeypatch,
        search_results=[{"identifier": "2023-00018-FIC", "uri": FIC_18["uri"]}],
        records={FIC_18["uri"]: FIC_18},
        recent=[],
    )

    assert cascflow_module.find_accession("2023-00018-FIC") == FIC_18
    search_params = requests_made[0][1]
    assert search_params["q"] == 'identifier:"2023-00018-FIC"'
    assert search_params["type[]"] == "accession"


def test_find_accession_finds_a_recent_accession_the_index_lacks(monkeypatch):
    requests_made = fake_accession_api(
        monkeypatch,
        search_results=[],
        records={},
        recent=[
            {"uri": "/repositories/2/accessions/1", "id_0": "2023", "id_1": "00017"},
            {"uri": "/repositories/2/accessions/2", "id_0": "2023", "id_1": "00019"},
            FIC_18,
        ],
    )

    assert cascflow_module.find_accession("2023-00018-FIC") == FIC_18
    listing_params = [params for uri, params in requests_made if uri.endswith("/accessions")]
    assert [params["page"] for params in listing_params] == [1, 2]
    assert all("modified_since" in params for params in listing_params)


def test_find_accession_counts_an_accession_found_both_ways_once(monkeypatch):
    fake_accession_api(
        monkeypatch,
        search_results=[{"identifier": "2023-00018-FIC", "uri": FIC_18["uri"]}],
        records={FIC_18["uri"]: FIC_18},
        recent=[FIC_18],
    )

    assert cascflow_module.find_accession("2023-00018-FIC") == FIC_18


def test_find_accession_ignores_a_stale_search_hit(monkeypatch):
    fake_accession_api(
        monkeypatch,
        search_results=[
            {"identifier": "2023-00018-FIC", "uri": "/repositories/2/accessions/9"},
            {"identifier": "2023-00018-FIC", "uri": FIC_18["uri"]},
        ],
        records={FIC_18["uri"]: FIC_18},
        recent=[],
    )

    assert cascflow_module.find_accession("2023-00018-FIC") == FIC_18


def test_find_accession_needs_the_whole_identifier(monkeypatch):
    fake_accession_api(
        monkeypatch,
        search_results=[{"identifier": "2023-00018-FIC", "uri": FIC_18["uri"]}],
        records={FIC_18["uri"]: FIC_18},
        recent=[FIC_18],
    )

    with pytest.raises(ValueError, match="ACCESSION NOT FOUND: 2023-00018"):
        cascflow_module.find_accession("2023-00018")


def test_find_accession_raises_on_multiple_matches(monkeypatch):
    twin = dict(FIC_18, uri="/repositories/2/accessions/249")
    fake_accession_api(
        monkeypatch,
        search_results=[{"identifier": "2023-00018-FIC", "uri": FIC_18["uri"]}],
        records={FIC_18["uri"]: FIC_18},
        recent=[twin],
    )

    with pytest.raises(ValueError, match="MULTIPLE ACCESSIONS FOUND"):
        cascflow_module.find_accession("2023-00018-FIC")


def test_accession_identifier_joins_the_filled_parts():
    assert cascflow_module.accession_identifier(FIC_18) == "2023-00018-FIC"
    assert cascflow_module.accession_identifier({"id_0": "1995"}) == "1995"


def test_find_accession_rejects_a_quote_in_the_identifier():
    with pytest.raises(ValueError, match="INVALID ACCESSION IDENTIFIER"):
        cascflow_module.find_accession('2023-00018" OR "x')


def test_find_digital_object_uri_returns_the_ref_or_none(monkeypatch):
    found = {"bag": [{"ref": "/repositories/2/digital_objects/7"}], "missing": []}

    def fake_archivesspace_get(uri, params=None):
        assert uri == "/repositories/2/find_by_id/digital_objects"
        return FakeResponse({"digital_objects": found[params["digital_object_id[]"]]})

    monkeypatch.setattr(cascflow_module, "archivesspace_get", fake_archivesspace_get)

    assert cascflow_module.find_digital_object_uri("bag") == "/repositories/2/digital_objects/7"
    assert cascflow_module.find_digital_object_uri("missing") is None


def test_create_digital_object_record_posts_it_as_given(monkeypatch):
    posted = {}

    def fake_archivesspace_post(uri, obj):
        posted.update(uri=uri, obj=obj)
        return FakePostResponse({"status": "Created", "uri": "/repositories/2/digital_objects/9"})

    monkeypatch.setattr(cascflow_module, "archivesspace_post", fake_archivesspace_post)
    monkeypatch.setattr(cascflow_module, "config", lambda key, default=None: default or "https://example.org/staff")
    digital_object = {"digital_object_id": "2023-00018__SmithAB", "title": "T", "publish": False}

    uri = cascflow_module.create_digital_object_record(digital_object)

    assert uri == "/repositories/2/digital_objects/9"
    assert posted == {"uri": "/repositories/2/digital_objects", "obj": digital_object}


def test_create_digital_object_record_raises_on_an_error_response(monkeypatch):
    monkeypatch.setattr(
        cascflow_module,
        "archivesspace_post",
        lambda uri, obj: FakePostResponse(
            {"error": {"digital_object_id": ["Must be unique"]}}, status_code=400
        ),
    )

    with pytest.raises(RuntimeError, match="DIGITAL OBJECT NOT CREATED"):
        cascflow_module.create_digital_object_record({"digital_object_id": "x", "title": "x"})


def test_link_digital_object_to_accession_adds_an_instance(monkeypatch):
    posted = {}
    monkeypatch.setattr(
        cascflow_module,
        "archivesspace_get",
        lambda uri, params=None: FakeResponse({"uri": uri, "lock_version": 3, "instances": []}),
    )

    def fake_archivesspace_post(uri, obj):
        posted.update(uri=uri, obj=obj)
        return FakePostResponse({"status": "Updated"})

    monkeypatch.setattr(cascflow_module, "archivesspace_post", fake_archivesspace_post)

    added = cascflow_module.link_digital_object_to_accession(
        "/repositories/2/accessions/248", "/repositories/2/digital_objects/9"
    )

    assert added is True
    assert posted["uri"] == "/repositories/2/accessions/248"
    assert posted["obj"]["lock_version"] == 3
    assert posted["obj"]["instances"] == [
        {"instance_type": "digital_object", "digital_object": {"ref": "/repositories/2/digital_objects/9"}}
    ]


def test_link_digital_object_to_accession_skips_an_existing_link(monkeypatch):
    monkeypatch.setattr(
        cascflow_module,
        "archivesspace_get",
        lambda uri, params=None: FakeResponse(
            {
                "uri": uri,
                "instances": [
                    {
                        "instance_type": "digital_object",
                        "digital_object": {"ref": "/repositories/2/digital_objects/9"},
                    }
                ],
            }
        ),
    )

    def fail_post(uri, obj):
        raise AssertionError("should not post")

    monkeypatch.setattr(cascflow_module, "archivesspace_post", fail_post)

    assert (
        cascflow_module.link_digital_object_to_accession(
            "/repositories/2/accessions/248", "/repositories/2/digital_objects/9"
        )
        is False
    )


def test_sort_file_versions_places_bagit_tag_manifest_before_legacy_entries():
    file_versions = [
        {"use_statement": "URL-Redirected"},
        {"use_statement": "BagIt-Tag-Manifest"},
        {"use_statement": "OCFL-Object-Inventory"},
    ]

    assert [fv["use_statement"] for fv in cascflow_module.sort_file_versions(file_versions)] == [
        "OCFL-Object-Inventory",
        "BagIt-Tag-Manifest",
        "URL-Redirected",
    ]


def test_package_exports_the_accession_helpers():
    import cascflow

    for name in (
        "accession_identifier",
        "find_accession",
        "find_digital_object_uri",
        "create_digital_object_record",
        "link_digital_object_to_accession",
    ):
        assert callable(getattr(cascflow, name))
        assert name in cascflow.__all__


def test_validation_failed_is_a_runtime_error_exported_at_the_top_level():
    import cascflow

    assert issubclass(cascflow.ValidationFailed, RuntimeError)
    with pytest.raises(RuntimeError, match="NEED REVIEW"):
        raise cascflow.ValidationFailed("❌ DELIVERIES NEED REVIEW")
