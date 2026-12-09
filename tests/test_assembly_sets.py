from tola.assembly.set import choose_dataset_ids


def test_choose_dataset_ids():
    # Simple case where output is the same as the number of input datasets
    ds_run_accs = {
        "Y": {"c"},
        "Z": {"a", "b"},
    }
    assert choose_dataset_ids(
        ["a", "b", "c"],
        ds_run_accs,
    ) == ("Y", "Z")

    # More datasets to choose between
    ds_run_accs = {
        "X1": {"a", "b"},
        "X2": {"a", "b"},
        "X3": {"c"},
        "Y": {"d", "e"},
        "Z": {"a", "b", "c"},
    }

    # Choose shortest list of datasets that cover the run accessions
    assert choose_dataset_ids(
        ["a", "b", "c", "d", "e"],
        ds_run_accs,
    ) == ("Y", "Z")

    # Return the latest dataset (biggest ID)
    assert choose_dataset_ids(
        ["a", "b"],
        ds_run_accs,
    ) == ("X2",)

    # Run accession not present in datasets
    assert (
        choose_dataset_ids(
            ["a", "b", "f"],
            ds_run_accs,
        )
        is None
    )
