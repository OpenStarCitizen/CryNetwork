#pragma once

#include <algorithm>
#include <CrySystem/TimeValue.h>

class CLeakyBucket
{
public:
	CLeakyBucket() = default;

	void Add(float amount)
	{
		if (amount > 0.0f)
		{
			m_currentLevel += amount;
		}
	}

	void Leak(CTimeValue now, float leakRate)
	{
		const float elapsedSeconds = static_cast<float>((now - m_lastLeak).GetSecondsAsDouble());
		m_currentLevel -= (std::max)(0.0f, elapsedSeconds * leakRate);
		if (m_currentLevel < 0.0f)
		{
			m_currentLevel = 0.0f;
		}
		m_lastLeak = now;
	}

	float GetCurrentLevel() const
	{
		return m_currentLevel;
	}

private:
	float m_currentLevel = 0.0f;
	CTimeValue m_lastLeak;
};
