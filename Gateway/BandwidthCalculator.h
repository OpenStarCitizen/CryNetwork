#pragma once

#include <cstdint>

struct SNetPacketCalculatorConfig final : public StartupConfig::IConfig
{
public:
	StartupConfig::SValue<float> measurement_interval;
	StartupConfig::SValue<float> aggregation_period;

private:
	friend struct StartupConfig::SAutoRegisterConfig<SNetPacketCalculatorConfig>;
	explicit SNetPacketCalculatorConfig(StartupConfig::IConfigManager* pManager);
};

class CPingCalculator
{
public:
	void AddSample(float sample);
	float GetAverage() const;
	float GetLast() const;

private:
	CIGRWLock m_lock;
	CFixedDeque<float, 16> m_deque;
	float m_total = 0.0f;
};

class CPacketRateCalculator
{
public:
	struct SPacketRateStats
	{
		float m_bytesPerSecond = 0.0f;
		float m_packetsPerSecond = 0.0f;
		float m_lossRate = 0.0f;
	};

	struct SEntry
	{
		CTimeValue m_asyncTime;
		uint64_t m_numPackets = 0;
		uint64_t m_numBytes = 0;
		uint64_t m_numLostPackets = 0;
	};

	explicit CPacketRateCalculator(const SNetPacketCalculatorConfig* pConfig);

	SPacketRateStats GetStatistics(CTimeValue asyncTime) const;
	void AddEntry(CTimeValue asyncTime, uint64_t numPackets, uint64_t numBytes, uint64_t numLostPackets);

private:
	const SNetPacketCalculatorConfig* m_config;
	mutable CIGCriticalSection m_lock;
	mutable CFixedDeque<SEntry, 128> m_entries;
};
