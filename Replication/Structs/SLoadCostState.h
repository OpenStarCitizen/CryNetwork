#pragma once

#include <algorithm>
#include <cmath>
#include <cstdint>
#include "SLoadCostReport.h"

struct SLoadCostState
{
	SLoadCostReport lastSent;
	uint32_t sequence = 0;
	uint8_t retryCount = 0;
	bool retryRequested = false;

	bool ShouldSend(const SLoadCostReport& report, float elapsed, float interval, float scoreTolerance, int entityTolerance) const
	{
		const uint32_t change = report.totalBinds > lastSent.totalBinds
			? report.totalBinds - lastSent.totalBinds
			: lastSent.totalBinds - report.totalBinds;
		return retryRequested || std::abs(report.score - lastSent.score) >= scoreTolerance
			|| elapsed >= interval || change >= static_cast<uint32_t>(std::max(0, entityTolerance));
	}

	void OnQueued(const SLoadCostReport& report)
	{
		lastSent = report;
		++sequence;
		retryRequested = false;
	}

	void OnDelivery(uint32_t sentSequence, bool delivered, int retryLimit)
	{
		if (sentSequence != sequence)
		{
			return;
		}
		if (!delivered && ++retryCount < retryLimit)
		{
			retryRequested = true;
			return;
		}
		retryCount = 0;
	}
};
