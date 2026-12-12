#pragma once

#include <algorithm>
#include <atomic>
#include <cstddef>

struct SLoadCostBias
{
	float reserved = 0.0f;
	float streaming = 0.0f;

	float Estimate(float confirmed) const
	{
		return std::max(reserved, confirmed + streaming);
	}

	static void ApplyDelta(std::atomic<SLoadCostBias>& bias, float reservedDelta, float streamingDelta)
	{
		SLoadCostBias current = bias.load();
		while (!bias.compare_exchange_weak(current, { current.reserved + reservedDelta, current.streaming + streamingDelta }))
		{
		}
	}

	static void SetStreaming(std::atomic<SLoadCostBias>& bias, float streamingBias)
	{
		SLoadCostBias current = bias.load();
		while (!bias.compare_exchange_weak(current, { current.reserved, streamingBias }))
		{
		}
	}
};

static_assert(sizeof(SLoadCostBias) == 8);
static_assert(offsetof(SLoadCostBias, reserved) == 0);
static_assert(offsetof(SLoadCostBias, streaming) == 4);
