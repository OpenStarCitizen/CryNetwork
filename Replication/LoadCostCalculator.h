#pragma once

#include <array>
#include <cstdint>
#include <memory>
#include <CryServices/IMetrics.h>
#include <CrySystem/TimeValue.h>
#include "Structs/SLoadCostHistory.h"
#include "Structs/SLoadCostState.h"

class CReplicationViewNetworked;
struct SLoadCostCalculatorConfig;
struct SLoadCostMetrics;

class CLoadCostCalculator
{
public:
	explicit CLoadCostCalculator(CReplicationViewNetworked& view);
	void CalculateAndMaybeSend(uint32_t pendingBinds, uint32_t fullyBound);

private:
	SLoadCostReport Calculate(uint32_t pendingBinds, uint32_t fullyBound);
	void Publish(const SLoadCostMetrics& metrics) const;

	const SLoadCostCalculatorConfig& m_config;
	CReplicationViewNetworked& m_view;
	SLoadCostState m_delivery;
	CTimeValue m_lastSendTime{0LL};
	CTimeValue m_lastCpuTime{0LL};
	SLoadCostHistory m_history;
	std::array<std::shared_ptr<Metrics::IVariableMetric<Metrics::IGauge>>, 24> m_gauges;
};
