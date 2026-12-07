#include "StdAfx.h"
#include "TrafficShaper.h"

#include <algorithm>
#include <cstdlib>
#include "CigAssert.h"

SRMQTrafficShaperConfig::SRMQTrafficShaperConfig(StartupConfig::IConfigManager* pManager)
	: StartupConfig::IConfig(pManager, "net_rmq", "traffic_shaper", "RMQ Traffic Shaper Configuration")
	, bbr_enabled(this, "bbr_enabled", "", false)
	, rate_limit_mode(this, "rate_limit_mode", "", 1)
	, max_inflight_bytes(this, "max_inflight_bytes", "", 0x7FFFFFFF)
	, min_inflight_allowance(this, "min_inflight_allowance", "", 3036)
	, max_send_rate(this, "max_send_rate", "", 3.4028235e38f)
	, max_send_rate_client(this, "max_send_rate_client", "", 625000.0f)
	, max_send_rate_server(this, "max_send_rate_server", "", 12500000.0f)
	, max_send_rate_replicant_to_client(this, "max_send_rate_replicant_to_client", "", 1250000.0f)
	, max_send_rate_replicant_to_server(this, "max_send_rate_replicant_to_server", "", 12500000.0f)
	, round_trip_max_samples(this, "round_trip_max_samples", "", 0x7FFFFFFF)
	, round_trip_max_age(this, "round_trip_max_age", "", 10.0f)
	, round_trip_max_round_trips(this, "round_trip_max_round_trips", "", 4.0f)
	, delivery_rate_max_samples(this, "delivery_rate_max_samples", "", 0x7FFFFFFF)
	, delivery_rate_max_age(this, "delivery_rate_max_age", "", 1.0f)
	, delivery_rate_max_round_trips(this, "delivery_rate_max_round_trips", "", 4.0f)
	, send_pacing_min_bytes(this, "send_pacing_min_bytes", "", 1518.0f)
	, startup_rate_gain(this, "startup_rate_gain", "", 2.88539f)
	, startup_bdp_gain(this, "startup_bdp_gain", "", 2.88539f)
	, startup_rounds(this, "startup_rounds", "", 3)
	, startup_steady_rate_tolerance(this, "startup_steady_rate_tolerance", "", 1.25f)
	, startup_steady_rtt_tolerance(this, "startup_steady_rtt_tolerance", "", 1.1f)
	, backlog_panic_ratio(this, "backlog_panic_ratio", "", 1.5f)
{
}

static StartupConfig::SAutoRegisterConfig<SRMQTrafficShaperConfig> g_AutoRegConfigSRMQTrafficShaperConfig;

namespace cig
{
	namespace rmq
	{
		const CTrafficShaper::CController::SGains CTrafficShaper::CController::s_probeBandwidthGains[8] =
		{
			{ 1.25f, 1.25f },
			{ 0.75f, 0.75f },
			{ 1.0f, 1.0f },
			{ 1.0f, 1.0f },
			{ 1.0f, 1.0f },
			{ 1.0f, 1.0f },
			{ 1.0f, 1.0f },
			{ 1.0f, 1.0f },
		};

		CTrafficShaper::CTrafficShaper(const SConnectionInfo& connectionInfo)
			: m_config(&ICigStartupConfig::GetConfig<SRMQTrafficShaperConfig>())
			, m_connectionInfo(&connectionInfo)
			, m_lastSendBeginTime(gEnv->pTimer->GetAsyncTime())
			, m_lastSendTime(m_lastSendBeginTime)
		{
			m_goodput.m_lastDeliveryTime = m_lastSendBeginTime;
			m_controller.m_connectionInfo = &connectionInfo;
		}

		void CTrafficShaper::CController::ChangePhaseAndRound(EPhase nextPhase, uint32_t nextRound, const SStatus& status)
		{
			m_phase = nextPhase;
			m_currentRound = nextRound;
			m_roundStartStatus = status;
			const CTimeValue now = gEnv->pTimer->GetAsyncTime();
			m_roundEndTime = now + CTimeValue::FromSeconds(status.m_minDeliveryDelay);
		}

		bool CTrafficShaper::CController::CheckPhaseExit(const SStatus& status, const SRMQTrafficShaperConfig& config)
		{
			if (gEnv->pTimer->GetAsyncTime() < m_roundEndTime)
			{
				return false;
			}

			switch (m_phase)
			{
			case EPhase::Startup:
			{
				if (status.m_minRTT >= static_cast<double>(config.startup_steady_rtt_tolerance.GetValue()) * m_roundStartStatus.m_minRTT
					&& m_roundStartStatus.m_minRTT > 0.0)
				{
					m_phase = EPhase::Drain;
					m_currentRound = 0;
					return true;
				}

				if (status.m_maxDeliveryRate <= static_cast<double>(config.startup_steady_rate_tolerance.GetValue()) * m_roundStartStatus.m_maxDeliveryRate
					&& status.m_maxDeliveryRate > 0.0)
				{
					ChangePhaseAndRound(EPhase::Startup, m_currentRound + 1, status);
					if (m_currentRound < static_cast<uint32_t>(config.startup_rounds.GetValue()))
					{
						return false;
					}
					m_phase = EPhase::Drain;
					m_currentRound = 0;
					return true;
				}

				m_phase = EPhase::Startup;
				m_currentRound = 0;
				return true;
			}
			case EPhase::Drain:
			{
				m_phase = EPhase::ProbeBW;
				m_currentRound = static_cast<uint32_t>(std::rand() & 7);
				return true;
			}
			case EPhase::ProbeBW:
			{
				m_phase = EPhase::ProbeBW;
				m_currentRound = (m_currentRound + 1) & 7;
				return true;
			}
			default:
				return false;
			}
		}

		CTrafficShaper::CController::SGains CTrafficShaper::CController::GetGainValues(const SRMQTrafficShaperConfig& config) const
		{
			switch (m_phase)
			{
			case EPhase::Startup:
				return { config.startup_rate_gain.GetValue(), config.startup_bdp_gain.GetValue() };
			case EPhase::Drain:
				return { 1.0f / config.startup_rate_gain.GetValue(), 1.0f / config.startup_bdp_gain.GetValue() };
			case EPhase::ProbeBW:
				return s_probeBandwidthGains[m_currentRound];
			default:
				CRY_ASSERT(false, "Unhandled phase in switch statement");
				return { 1.0f, 1.0f };
			}
		}

		CTrafficShaper::CController::SGains CTrafficShaper::CController::Update(
			const SStatus& status,
			const SRMQTrafficShaperConfig& config)
		{
			bool shouldEvaluateExit = true;
			switch (m_phase)
			{
			case EPhase::Startup:
				if (status.m_isApplicationLimited || status.m_backlogBytes == 0)
				{
					ChangePhaseAndRound(EPhase::Startup, 0, status);
				}
				break;
			case EPhase::Drain:
				break;
			case EPhase::ProbeBW:
				if (status.m_isBacklogPanic)
				{
					ChangePhaseAndRound(EPhase::Startup, 0, status);
					shouldEvaluateExit = false;
				}
				break;
			default:
				CRY_ASSERT(false, "Unhandled phase in switch statement");
				ChangePhaseAndRound(EPhase::Startup, 0, status);
				if (!status.m_isApplicationLimited && status.m_backlogBytes > 0)
				{
					shouldEvaluateExit = false;
				}
				break;
			}

			if (shouldEvaluateExit && CheckPhaseExit(status, config))
			{
				m_roundStartStatus = status;
				m_roundEndTime = gEnv->pTimer->GetAsyncTime() + CTimeValue::FromSeconds(status.m_minDeliveryDelay);
			}

			return GetGainValues(config);
		}

		double CTrafficShaper::GetMaxSendRate() const
		{
			float maxRate = m_config->max_send_rate.GetValue();
			switch (m_connectionInfo->m_localHostType)
			{
			case EHostType::Replicant:
			{
				if (m_connectionInfo->m_remoteHostType == EHostType::GameServer)
				{
					maxRate = std::min(maxRate, m_config->max_send_rate_replicant_to_server.GetValue());
				}
				else if (m_connectionInfo->m_remoteHostType == EHostType::GameClient)
				{
					maxRate = std::min(maxRate, m_config->max_send_rate_replicant_to_client.GetValue());
				}
				break;
			}
			case EHostType::GameServer:
				maxRate = std::min(maxRate, m_config->max_send_rate_server.GetValue());
				break;
			case EHostType::GameClient:
				maxRate = std::min(maxRate, m_config->max_send_rate_client.GetValue());
				break;
			default:
				break;
			}

			double effectiveRate = static_cast<double>(maxRate);
			if (m_config->bbr_enabled.GetValue() && !m_goodput.m_maxDeliveryRate.IsEmpty())
			{
				const double deliveryRate = m_goodput.m_maxDeliveryRate.GetMax();
				if (deliveryRate > 0.0)
				{
					effectiveRate = std::min(effectiveRate, deliveryRate);
				}
			}

			return effectiveRate;
		}

		void CTrafficShaper::RemoveInflightPacket(uint64_t packetBytes, bool reliable)
		{
			if (reliable)
			{
				CRY_ASSERT(m_inflight.m_numReliablePackets > 0);
				--m_inflight.m_numReliablePackets;
				CRY_ASSERT(m_inflight.m_numReliableBytes >= packetBytes);
				m_inflight.m_numReliableBytes -= packetBytes;
			}
			else
			{
				CRY_ASSERT(m_inflight.m_numUnreliablePackets > 0);
				--m_inflight.m_numUnreliablePackets;
				CRY_ASSERT(m_inflight.m_numUnreliableBytes >= packetBytes);
				m_inflight.m_numUnreliableBytes -= packetBytes;
			}

			if (m_applicationLimitedUntil > 0)
			{
				m_applicationLimitedUntil -= static_cast<int64_t>(packetBytes);
			}
		}

		void CTrafficShaper::OnSendsBegin(uint64_t backlogBytes)
		{
			const CTimeValue now = gEnv->pTimer->GetAsyncTime();
			const double secondsSinceLastSend = (now - m_lastSendTime).GetSecondsAsDouble();
			CRY_ASSERT(secondsSinceLastSend >= 0.0);

			m_lastSendBeginTime = now;

			double targetSendRate = GetMaxSendRate();
			double targetInflightBytes = static_cast<double>(m_config->max_inflight_bytes.GetValue());
			if (targetSendRate > 0.0)
			{
				const double minRttSeconds = m_goodput.m_minRoundTrip.IsEmpty() ? 0.0 : m_goodput.m_minRoundTrip.GetMin();
				if (minRttSeconds > 0.0)
				{
					const double bdpBytes = std::max(
						static_cast<double>(m_config->min_inflight_allowance.GetValue()),
						minRttSeconds * targetSendRate);
					targetInflightBytes = std::min(targetInflightBytes, bdpBytes);
				}
			}

			if (m_config->bbr_enabled.GetValue())
			{
				const double minRttSeconds = m_goodput.m_minRoundTrip.IsEmpty() ? 0.0 : m_goodput.m_minRoundTrip.GetMin();
				if (std::max(secondsSinceLastSend, minRttSeconds) > 0.0)
				{
					CController::SStatus status;
					status.m_backlogBytes = backlogBytes;
					status.m_inflightBytes = m_inflight.m_numReliableBytes + m_inflight.m_numUnreliableBytes;
					status.m_minRTT = minRttSeconds;
					status.m_minDeliveryDelay = secondsSinceLastSend;
					status.m_maxDeliveryRate = targetSendRate;
					status.m_isApplicationLimited = m_applicationLimitedUntil > 0;
					status.m_isBacklogPanic = static_cast<double>(backlogBytes) >=
						static_cast<double>(m_config->backlog_panic_ratio.GetValue()) * targetInflightBytes;

					const CController::SGains gains = m_controller.Update(status, *m_config);
					targetSendRate *= static_cast<double>(gains.m_rateGain);
					targetInflightBytes *= static_cast<double>(gains.m_bdpGain);
				}
			}

			CRY_ASSERT(targetSendRate >= 0.0);
			const double intervalAllowance = std::max(0.0, targetSendRate * secondsSinceLastSend);
			m_rateAllowance = std::min(m_rateAllowanceAtLastSend + intervalAllowance, intervalAllowance);

			CRY_ASSERT(targetInflightBytes >= 0.0);
			const uint64_t targetInflightCount = static_cast<uint64_t>(std::max(1.0, targetInflightBytes));
			const uint64_t currentInflightBytes = m_inflight.m_numReliableBytes + m_inflight.m_numUnreliableBytes;
			m_inflightAllowance = (targetInflightCount > currentInflightBytes)
				? static_cast<int64_t>(targetInflightCount - currentInflightBytes)
				: 0;
		}
	}
}
