#include "StdAfx.h"
#include "BandwidthCalculator.h"
#include <algorithm>
#include <cfloat>

static StartupConfig::SAutoRegisterConfig<SNetPacketCalculatorConfig> g_AutoRegConfigSNetPacketCalculatorConfig;

SNetPacketCalculatorConfig::SNetPacketCalculatorConfig(StartupConfig::IConfigManager* pManager)
	: StartupConfig::IConfig(pManager, "net", "packet_calculator", "Packet Rate Calculator Configuration")
	, measurement_interval(this, "measurement_interval", 1.0f)
	, aggregation_period(this, "aggregation_period", 0.1f)
{
}

void CPingCalculator::AddSample(float sample)
{
	CryAutoWriteLock<CIGRWLock> lock(m_lock, "void __cdecl CPingCalculator::AddSample(float)");
	if (m_deque.size() == 16)
	{
		m_total -= m_deque.front();
		m_deque.pop_front();
	}
	m_total += sample;
	m_deque.push_back(sample);
}

float CPingCalculator::GetAverage() const
{
	CryAutoReadLock<CIGRWLock> lock(m_lock, "float __cdecl CPingCalculator::GetAverage(void) const");
	if (m_deque.empty())
	{
		return 0.0f;
	}
	return m_total / static_cast<float>(m_deque.size());
}

float CPingCalculator::GetLast() const
{
	CryAutoReadLock<CIGRWLock> lock(m_lock, "float __cdecl CPingCalculator::GetLast(void) const");
	if (m_deque.empty())
	{
		return 0.0f;
	}
	return m_deque.back();
}

CPacketRateCalculator::CPacketRateCalculator(const SNetPacketCalculatorConfig* pConfig)
	: m_config(pConfig)
{
}

CPacketRateCalculator::SPacketRateStats CPacketRateCalculator::GetStatistics(CTimeValue asyncTime) const
{
	CryAutoLock<CIGCriticalSection> lock(m_lock, "struct SPacketRateStats __cdecl CPacketRateCalculator::GetStatistics(class CTimeValue) const");

	SPacketRateStats stats;
	if (m_entries.size() < 2)
	{
		return stats;
	}

	const CTimeValue& lastEntryTime = m_entries.back().m_asyncTime;
	if (asyncTime < lastEntryTime)
	{
		asyncTime = lastEntryTime;
	}

	const CTimeValue measurementInterval(static_cast<double>(m_config->measurement_interval.Get()));
	while (m_entries.size() > 2 && (asyncTime - m_entries.front().m_asyncTime) > measurementInterval)
	{
		m_entries.pop_front();
	}

	const SEntry& first = m_entries.front();
	const SEntry& last = m_entries.back();
	const float elapsedSeconds = static_cast<float>((asyncTime - first.m_asyncTime).GetSecondsAsDouble());
	if (elapsedSeconds <= FLT_EPSILON)
	{
		return stats;
	}

	const float invElapsed = 1.0f / elapsedSeconds;
	const uint64_t deltaPackets = last.m_numPackets - first.m_numPackets;
	const uint64_t deltaBytes = last.m_numBytes - first.m_numBytes;
	const uint64_t deltaLostPackets = last.m_numLostPackets - first.m_numLostPackets;

	stats.m_bytesPerSecond = static_cast<float>(deltaBytes) * invElapsed;
	stats.m_packetsPerSecond = static_cast<float>(deltaPackets) * invElapsed;
	if (deltaPackets != 0)
	{
		const float rawLossRate = static_cast<float>(deltaLostPackets) / static_cast<float>(deltaPackets);
		stats.m_lossRate = std::min(std::max(0.0f, rawLossRate), 1.0f);
	}

	return stats;
}

void CPacketRateCalculator::AddEntry(CTimeValue asyncTime, uint64_t numPackets, uint64_t numBytes, uint64_t numLostPackets)
{
	const CTimeValue aggregationPeriod(static_cast<double>(m_config->aggregation_period.Get()));
	const uint64_t totalBytesWithHeader = numBytes + 94 * numPackets;

	CryAutoLock<CIGCriticalSection> lock(m_lock, "void __cdecl CPacketRateCalculator::AddEntry(class CTimeValue,unsigned __int64,unsigned __int64,unsigned __int64)");

	if (m_entries.empty())
	{
		m_entries.push_back(SEntry{ asyncTime - aggregationPeriod, 0, 0, 0 });
		m_entries.push_back(SEntry{ asyncTime, numPackets, totalBytesWithHeader, numLostPackets });
		return;
	}

	SEntry& backEntry = m_entries.back();
	const CTimeValue delta = asyncTime - backEntry.m_asyncTime;
	if (delta >= aggregationPeriod)
	{
		if (delta >= (aggregationPeriod * 2.0))
		{
			m_entries.push_back(SEntry{ asyncTime - aggregationPeriod, backEntry.m_numPackets, backEntry.m_numBytes, backEntry.m_numLostPackets });
		}
		const SEntry& prevEntry = m_entries.back();
		m_entries.push_back(SEntry{
			asyncTime,
			prevEntry.m_numPackets + numPackets,
			prevEntry.m_numBytes + totalBytesWithHeader,
			prevEntry.m_numLostPackets + numLostPackets });
	}
	else
	{
		backEntry.m_numPackets += numPackets;
		backEntry.m_numBytes += totalBytesWithHeader;
		backEntry.m_numLostPackets += numLostPackets;
	}
}
