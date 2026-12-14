"""Restless Protocol v1 patch application (SPEC.md: Patch operations).

Pure: the input document is never mutated. Structurally invalid
ops/paths raise :class:`PatchError` (wire code ``bad_request``); a client
whose replica cannot apply a diff has diverged and must re-subscribe.
"""
from __future__ import annotations

import copy
from typing import Any


class PatchError(ValueError):
    code = "bad_request"


def _is_index(seg: Any) -> bool:
    return isinstance(seg, int) and not isinstance(seg, bool)


def _child(container: Any, seg: Any) -> Any:
    if isinstance(container, dict):
        if _is_index(seg):
            seg = str(seg)  # numeric segment into an object coerces
        if not isinstance(seg, str) or seg not in container:
            raise PatchError(f"missing object key {seg!r}")
        return container[seg]
    if isinstance(container, list):
        if not _is_index(seg):
            raise PatchError(f"string segment {seg!r} into an array is invalid")
        if not 0 <= seg < len(container):
            raise PatchError(f"array index {seg} out of range")
        return container[seg]
    raise PatchError("path traverses a non-container value")


def _parent(root: Any, path: list) -> Any:
    node = root
    for seg in path[:-1]:
        node = _child(node, seg)
        if not isinstance(node, (dict, list)):
            raise PatchError("intermediate path segment is not a container")
    return node


def _target(root: Any, path: list) -> Any:
    node = root
    for seg in path:
        node = _child(node, seg)
    return node


def apply_patch(doc: Any, patch: Any) -> Any:
    if not isinstance(patch, list):
        raise PatchError("patch must be an array of ops")
    root = copy.deepcopy(doc)
    for op in patch:
        if not isinstance(op, dict):
            raise PatchError("patch op must be an object")
        kind, path = op.get("op"), op.get("path")
        if not isinstance(path, list) or any(
            not (isinstance(s, str) or _is_index(s)) for s in path
        ):
            raise PatchError("patch path must be an array of strings/indices")

        if kind == "set":
            if "value" not in op:
                raise PatchError("set op requires a value")
            value = copy.deepcopy(op["value"])
            if not path:
                root = value
                continue
            parent, key = _parent(root, path), path[-1]
            if isinstance(parent, list):
                if not _is_index(key):
                    raise PatchError("string segment into an array is invalid")
                if key == len(parent):
                    parent.append(value)
                elif 0 <= key < len(parent):
                    parent[key] = value
                else:
                    raise PatchError(f"set index {key} out of range")
            elif isinstance(parent, dict):
                parent[str(key) if _is_index(key) else key] = value
            else:
                raise PatchError("set parent is not a container")

        elif kind == "delete":
            if not path:
                raise PatchError("deleting the root is invalid")
            parent, key = _parent(root, path), path[-1]
            if isinstance(parent, list):
                if not _is_index(key) or not 0 <= key < len(parent):
                    raise PatchError(f"delete index {key!r} out of range")
                del parent[key]
            elif isinstance(parent, dict):
                k = str(key) if _is_index(key) else key
                if k not in parent:
                    raise PatchError(f"delete of missing key {k!r}")
                del parent[k]
            else:
                raise PatchError("delete parent is not a container")

        elif kind == "splice":
            index, delete_count, items = (
                op.get("index"), op.get("deleteCount"), op.get("items"))
            if not _is_index(index) or not _is_index(delete_count) \
                    or not isinstance(items, list):
                raise PatchError("splice requires integer index/deleteCount "
                                 "and an items array")
            target = root if not path else _target(root, path)
            if not isinstance(target, list):
                raise PatchError("splice target is not an array")
            if not 0 <= index <= len(target):
                raise PatchError(f"splice index {index} out of range")
            if delete_count < 0:
                raise PatchError("splice deleteCount must be >= 0")
            # deleteCount past the end clamps (JS Array.prototype.splice).
            target[index:index + delete_count] = copy.deepcopy(items)

        else:
            raise PatchError(f"unknown patch op {kind!r}")
    return root
