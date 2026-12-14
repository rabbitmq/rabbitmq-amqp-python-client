#!/bin/bash
set -e
version=$1
# Regex pattern for the valid strings
regex="^v([0-9]+)\.([0-9]+)\.([0-9]+)(-(alpha|beta|rc)\.([0-9]+))?$"

if [[ $version =~ $regex ]]; then
    # Convert the tag to a PEP 440 version: v1.2.3-rc.1 -> 1.2.3rc1
    pep_version="${BASH_REMATCH[1]}.${BASH_REMATCH[2]}.${BASH_REMATCH[3]}"
    case "${BASH_REMATCH[5]}" in
        alpha) pep_version="${pep_version}a${BASH_REMATCH[6]}" ;;
        beta)  pep_version="${pep_version}b${BASH_REMATCH[6]}" ;;
        rc)    pep_version="${pep_version}rc${BASH_REMATCH[6]}" ;;
    esac

    echo "Updating pyproject.toml version to: $pep_version"
    sed -i.bak -E "s/^version = \".*\"/version = \"${pep_version}\"/" pyproject.toml
    rm -f pyproject.toml.bak
    if ! git diff --quiet pyproject.toml; then
        git add pyproject.toml
        git commit -m "Bump version to ${pep_version}"
    fi

    echo "Creating tag with: $version"
    git tag -a -s -m "rabbitmq-amqp-python-client $version" "$version" && git push && git push --tags
    echo "Tag created: $version"
else
    echo "Invalid version $version"
    exit 1
fi
