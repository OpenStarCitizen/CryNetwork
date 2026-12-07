#pragma once

#include <CrySystem/TimeValue.h>
#include <EASTL/deque.h>
#include <EASTL/utility.h>
#include <cstdint>

class CMinFilter
{
public:
	void AddSample(CTimeValue time, double value, uint32_t maxSamples, float windowLengthSeconds);

	bool IsEmpty() const
	{
		return m_minsOfSamples.empty();
	}

	double GetMin() const
	{
		return m_minsOfSamples.front().second;
	}

	double GetMax() const
	{
		return m_minsOfSamples.back().second;
	}

private:
	eastl::deque<eastl::pair<CTimeValue, double>, eastl::allocator, 16> m_minsOfSamples;
};

class CMaxFilter
{
public:
	void AddSample(CTimeValue time, double value, uint32_t maxSamples, float windowLengthSeconds);

	bool IsEmpty() const
	{
		return m_maxsOfSamples.empty();
	}

	double GetMin() const
	{
		return m_maxsOfSamples.back().second;
	}

	double GetMax() const
	{
		return m_maxsOfSamples.front().second;
	}

private:
	eastl::deque<eastl::pair<CTimeValue, double>, eastl::allocator, 16> m_maxsOfSamples;
};
