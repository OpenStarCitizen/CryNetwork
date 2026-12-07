#include "StdAfx.h"
#include "MinMaxFilter.h"

void CMinFilter::AddSample(CTimeValue time, double value, uint32_t maxSamples, float windowLengthSeconds)
{
	CIG_PROFILE_FUNCTION(PROFILE_NETWORK);

	while (!m_minsOfSamples.empty())
	{
		const CTimeValue age = time - m_minsOfSamples.front().first;
		if (static_cast<float>(age.GetSecondsAsDouble()) <= windowLengthSeconds)
		{
			break;
		}
		m_minsOfSamples.pop_front();
	}

	while (!m_minsOfSamples.empty() && value <= m_minsOfSamples.back().second)
	{
		m_minsOfSamples.pop_back();
	}

	if (m_minsOfSamples.empty() || m_minsOfSamples.back().second < value)
	{
		while (!m_minsOfSamples.empty() && m_minsOfSamples.size() >= maxSamples)
		{
			m_minsOfSamples.pop_front();
		}
		m_minsOfSamples.emplace_back(time, value);
	}
}

void CMaxFilter::AddSample(CTimeValue time, double value, uint32_t maxSamples, float windowLengthSeconds)
{
	CIG_PROFILE_FUNCTION(PROFILE_NETWORK);

	while (!m_maxsOfSamples.empty())
	{
		const CTimeValue age = time - m_maxsOfSamples.front().first;
		if (static_cast<float>(age.GetSecondsAsDouble()) <= windowLengthSeconds)
		{
			break;
		}
		m_maxsOfSamples.pop_front();
	}

	while (!m_maxsOfSamples.empty() && m_maxsOfSamples.back().second <= value)
	{
		m_maxsOfSamples.pop_back();
	}

	if (m_maxsOfSamples.empty() || value < m_maxsOfSamples.back().second)
	{
		while (!m_maxsOfSamples.empty() && m_maxsOfSamples.size() >= maxSamples)
		{
			m_maxsOfSamples.pop_front();
		}
		m_maxsOfSamples.emplace_back(time, value);
	}
}
