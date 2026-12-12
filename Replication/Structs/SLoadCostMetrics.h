#pragma once

#include <algorithm>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <iterator>
#include <limits>

struct SLoadCostMetrics
{
	float score = 0.0f;
	float frameSeconds = 0.0f;
	float processingSeconds = 0.0f;
	uint64_t workingSet = 0;
	uint64_t totalPhysical = 0;
	double userSeconds = 0.0;
	double kernelSeconds = 0.0;
	float recvBitsPerSecond = 0.0f;
	float sentBitsPerSecond = 0.0f;
	float pendingBinds = 0.0f;
	float normalizedFrame = 0.0f;
	float normalizedMemory = 0.0f;
	float normalizedCpu = 0.0f;
	float normalizedRecv = 0.0f;
	float normalizedSent = 0.0f;
	float normalizedStreaming = 0.0f;
	float normalizedCombined = 0.0f;
	float weightedFrame = 0.0f;
	float weightedMemory = 0.0f;
	float weightedCpu = 0.0f;
	float weightedRecv = 0.0f;
	float weightedSent = 0.0f;
	float streamingMultiplier = 1.0f;
	float weightedCombined = 0.0f;

	float MeasureFrame(float frame, float processing, float target, float minimum, float sensitivity)
	{
		frameSeconds = std::max(frame, 0.0f);
		processingSeconds = std::max(processing, 0.0f);
		const float budget = std::max(std::max(minimum, 0.0f), target);
		normalizedFrame = budget > std::numeric_limits<float>::epsilon() ? processingSeconds / budget : 1.0f;
		weightedFrame = normalizedFrame * sensitivity;
		return target > 0.0f ? 1.0f : std::min(normalizedFrame, 1.0f);
	}

	void MeasureMemory(float share, float rssLimitMB, float threshold, float growth, float sensitivity)
	{
		double budget = static_cast<double>(totalPhysical) * share;
		if (rssLimitMB > 0.0f)
		{
			budget = std::min(budget, static_cast<double>(rssLimitMB) * 1024.0 * 1024.0);
		}
		budget *= std::max(threshold, 0.0f);
		normalizedMemory = budget > 0.0 ? static_cast<float>(static_cast<double>(workingSet) / budget) : 0.0f;
		const float penalty = normalizedMemory > 1.0f ? std::exp((normalizedMemory - 1.0f) * growth) - 1.0f : 0.0f;
		weightedMemory = penalty * sensitivity;
	}

	void MeasureStreaming(uint32_t pending, uint32_t fullyBound, int minimumBinds, float sensitivity)
	{
		pendingBinds = static_cast<float>(pending);
		const uint32_t minimum = static_cast<uint32_t>(std::max(1, minimumBinds));
		normalizedStreaming = fullyBound >= minimum ? pendingBinds / static_cast<float>(fullyBound) : 0.0f;
		streamingMultiplier = 1.0f + std::max(0.0f, sensitivity * normalizedStreaming);
	}

	void Combine(float frameSensitivity, float memorySensitivity, float cpuSensitivity, float recvSensitivity, float sentSensitivity, float combinedSensitivity, float minimumLoad)
	{
		float normalizedSum = 0.0f;
		float weightedSum = 0.0f;
		float count = 0.0f;
		const float sensitivities[] = { frameSensitivity, memorySensitivity, cpuSensitivity, recvSensitivity, sentSensitivity };
		const float normalized[] = { normalizedFrame, normalizedMemory, normalizedCpu, normalizedRecv, normalizedSent };
		const float weighted[] = { weightedFrame, weightedMemory, weightedCpu, weightedRecv, weightedSent };
		for (size_t factor = 0; factor < std::size(sensitivities); ++factor)
		{
			if (sensitivities[factor] > 0.0f)
			{
				normalizedSum += normalized[factor];
				weightedSum += weighted[factor];
				count += 1.0f;
			}
		}
		normalizedCombined = count > 0.0f ? normalizedSum / count : 0.0f;
		const float mean = count > 0.0f ? weightedSum / count : 0.0f;
		weightedCombined = mean * combinedSensitivity;
		const float peak = *std::max_element(std::begin(weighted), std::end(weighted));
		score = std::max(minimumLoad, (peak + weightedCombined) * streamingMultiplier);
	}
};

static_assert(sizeof(SLoadCostMetrics) == 0x78);
static_assert(offsetof(SLoadCostMetrics, workingSet) == 0x10);
static_assert(offsetof(SLoadCostMetrics, userSeconds) == 0x20);
static_assert(offsetof(SLoadCostMetrics, recvBitsPerSecond) == 0x30);
static_assert(offsetof(SLoadCostMetrics, normalizedFrame) == 0x3c);
static_assert(offsetof(SLoadCostMetrics, weightedFrame) == 0x58);
static_assert(offsetof(SLoadCostMetrics, weightedCombined) == 0x70);
