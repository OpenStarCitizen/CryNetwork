#pragma once

#include <cstdint>

#include "CommonDefs.h"
#include "Utils/MinMaxFilter.h"
#include "Platform/CryTimeValue.h"
#include "StartupConfig/CigStartupConfig.h"

struct SRMQTrafficShaperConfig : public StartupConfig::IConfig
{
	explicit SRMQTrafficShaperConfig(StartupConfig::IConfigManager* pManager);

	StartupConfig::SValue<bool> bbr_enabled;
	StartupConfig::SValue<int> rate_limit_mode;
	StartupConfig::SValue<int> max_inflight_bytes;
	StartupConfig::SValue<int> min_inflight_allowance;
	StartupConfig::SValue<float> max_send_rate;
	StartupConfig::SValue<float> max_send_rate_client;
	StartupConfig::SValue<float> max_send_rate_server;
	StartupConfig::SValue<float> max_send_rate_replicant_to_client;
	StartupConfig::SValue<float> max_send_rate_replicant_to_server;
	StartupConfig::SValue<int> round_trip_max_samples;
	StartupConfig::SValue<float> round_trip_max_age;
	StartupConfig::SValue<float> round_trip_max_round_trips;
	StartupConfig::SValue<int> delivery_rate_max_samples;
	StartupConfig::SValue<float> delivery_rate_max_age;
	StartupConfig::SValue<float> delivery_rate_max_round_trips;
	StartupConfig::SValue<float> send_pacing_min_bytes;
	StartupConfig::SValue<float> startup_rate_gain;
	StartupConfig::SValue<float> startup_bdp_gain;
	StartupConfig::SValue<int> startup_rounds;
	StartupConfig::SValue<float> startup_steady_rate_tolerance;
	StartupConfig::SValue<float> startup_steady_rtt_tolerance;
	StartupConfig::SValue<float> backlog_panic_ratio;
};

namespace cig
{
	namespace rmq
	{
		class CTrafficShaper
		{
		public:
			class CGoodput
			{
			public:
				CTimeValue m_lastDeliveryTime;
				uint64_t m_deliveredBytes = 0;
				CMinFilter m_minRoundTrip;
				CMaxFilter m_maxDeliveryRate;
			};

			class CController
			{
			public:
				enum class EPhase : int32_t
				{
					Startup = 0,
					Drain = 1,
					ProbeBW = 2,
				};

				struct alignas(8) SStatus
				{
					uint64_t m_backlogBytes = 0;
					uint64_t m_inflightBytes = 0;
					double m_minRTT = 0.0;
					double m_minDeliveryDelay = 0.0;
					double m_maxDeliveryRate = 0.0;
					bool m_isApplicationLimited = false;
					bool m_isBacklogPanic = false;
				};

				struct SGains
				{
					float m_rateGain;
					float m_bdpGain;
				};

				SGains Update(const SStatus& status, const SRMQTrafficShaperConfig& config);

				const SConnectionInfo* m_connectionInfo = nullptr;
				EPhase m_phase = EPhase::Startup;
				SStatus m_roundStartStatus;
				CTimeValue m_roundEndTime;
				uint32_t m_currentRound = 0;

			private:
				void ChangePhaseAndRound(EPhase nextPhase, uint32_t nextRound, const SStatus& status);
				bool CheckPhaseExit(const SStatus& status, const SRMQTrafficShaperConfig& config);
				SGains GetGainValues(const SRMQTrafficShaperConfig& config) const;

				static const SGains s_probeBandwidthGains[8];
			};

			struct SInflight
			{
				uint64_t m_numReliableBytes = 0;
				uint64_t m_numUnreliableBytes = 0;
				uint32_t m_numReliablePackets = 0;
				uint32_t m_numUnreliablePackets = 0;
			};

			CTrafficShaper(const SConnectionInfo& connectionInfo);

			void OnSendsBegin(uint64_t backlogBytes);
			double GetMaxSendRate() const;
			void RemoveInflightPacket(uint64_t packetBytes, bool reliable);

			const SRMQTrafficShaperConfig* m_config = nullptr;
			const SConnectionInfo* m_connectionInfo = nullptr;
			SInflight m_inflight;
			CGoodput m_goodput;
			CController m_controller;
			CTimeValue m_lastSendBeginTime;
			CTimeValue m_lastSendTime;
			double m_rateAllowanceAtLastSend = 0.0;
			double m_rateAllowance = 0.0;
			int64_t m_inflightAllowance = 0;
			int64_t m_applicationLimitedUntil = 0;
		};
	}
}
