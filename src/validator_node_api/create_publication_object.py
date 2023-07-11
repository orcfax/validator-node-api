"""Create a publication object for publication on-chain."""


def create_publication_object(
    fact_identifier: str, storage_id: str, datum_for_publication: dict
) -> dict:
    """Create the publication object for going on-chain.

    The object looks as follows:

    ```json
        {
            "tx_md": {
                "id": "urn:orcfax:fd0c45f0-c7a4-4aa8-b56d-40b9f6e4e755"
                "src": "urn:arweave:AF4V7mZ8Oa66M_im7Z9cQTSTsUwtKwWPXJB_nDtSuVM"
            },
            "datum": {
                "feed_id": "pf:<src>:BASE-REFERENCE",
                "created_at": 1715258569905,
                "body": {
                    "numerator": 1414213,
                    "denominator": 1000000
                }
            }
        }
    ```
    """

    return {
        "tx_md": {
            "id": f"{fact_identifier}",
            "src": f"urn:arweave:{storage_id}",
        },
        "datum": datum_for_publication,
    }
