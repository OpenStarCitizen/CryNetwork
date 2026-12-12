#pragma once

#include <algorithm>

struct SLoadCostHistory
{
	double userSeconds = 0.0;
	double kernelSeconds = 0.0;
	bool hasCpuSample = false;
	float smoothedRecv = -1.0f;
	float smoothedSent = -1.0f;
	float normalizedCpu = 0.0f;
	float weightedCpu = 0.0f;

	bool SampleCpu(double user, double kernel, float elapsed, float minimumInterval, float capacity, float frameScale, float sensitivity)
	{
		if (hasCpuSample)
		{
			if (elapsed < std::max(minimumInterval, 0.0f))
			{
				return false;
			}
			const double availableSeconds = static_cast<double>(capacity) * elapsed;
			if (capacity > 0.0f && availableSeconds > 0.0)
			{
				const double usedSeconds = (kernel - kernelSeconds) + (user - userSeconds);
				normalizedCpu = static_cast<float>(usedSeconds / availableSeconds) * frameScale;
				weightedCpu = normalizedCpu * sensitivity;
			}
		}
		userSeconds = user;
		kernelSeconds = kernel;
		hasCpuSample = true;
		return true;
	}

	static float SampleBandwidth(float rate, float capacity, float sensitivity, float blend, float& previous, float& normalized)
	{
		if (capacity <= 0.0f)
		{
			normalized = 0.0f;
			return 0.0f;
		}
		normalized = rate / capacity;
		if (previous >= 0.0f && blend > 0.0f)
		{
			previous += (normalized - previous) * std::min(blend, 1.0f);
		}
		else
		{
			previous = normalized;
		}
		return previous * sensitivity;
	}
};
