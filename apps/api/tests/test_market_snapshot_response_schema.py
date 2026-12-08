import pytest
from pydantic import ValidationError

from app.schemas.market import (
    MarketSnapshotBreadthBuckets,
    MarketSnapshotBreadthCompleteness,
    MarketSnapshotBreadthUniverse,
    MarketSnapshotIndexLeg,
)


@pytest.mark.parametrize(('model', 'field', 'value'), [
    (MarketSnapshotBreadthBuckets, 'advancers', True),
    (MarketSnapshotBreadthBuckets, 'decliners', '230'),
    (MarketSnapshotBreadthCompleteness, 'expected_symbol_count', True),
    (MarketSnapshotBreadthCompleteness, 'coverage_ratio', '0.95'),
    (MarketSnapshotBreadthUniverse, 'symbol_count', 935.0),
    (MarketSnapshotIndexLeg, 'observation_payload_match', 'true'),
])
def test_market_proof_does_not_coerce_invalid_evidence(model, field, value):
    with pytest.raises(ValidationError) as error:
        model.model_validate({field: value})

    assert error.value.errors()[0]['loc'] == (field,)
