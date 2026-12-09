#include "StdAfx.h"
#include "NetCVars.h"
#include "Network.h"
#include "Gateway/NetNub.h"
#include "Replication/ReplicationLayer.h"
#include "Replication/ReplicationModel.h"
#include "Replication/ReplicatedEntity.h"
#include "Replication/ReplicatedEntityClassRegistry.h"
#include "Replication/TerritoryManagerLegacy.h"
#include "Socket/AddressInfo.h"
#include "Socket/Hostname.h"
#include "Socket/InterfaceInfo.h"

#include <CryCore/CsvDebugFileWriter.h>
#include <CryCore/Memory/IMemoryManager.h>
#include <CryLocalization/ILocalizationManager.h>
#include <CryNetwork/DisconnectionErrorInfo.h>
#include <CrySystem/XML/IXml.h>

#include <algorithm>
#include <cctype>
#include <cerrno>
#include <cstdlib>
#include <cstring>
#include <map>
#include <utility>
#include <vector>

namespace
{
	struct SInternetSimProfileEntry
	{
		CryStringT<char> name = "default";
		float fLagMin = 0.0f;
		float fLagMax = 0.0f;
		uint32_t uLagMode = 0;
		uint32_t uCycleLength = 0;
		float fPacketLoss = 0.0f;
		uint32_t uBurstLength = 0;
		uint32_t uBandwidthLimit = 0;
		float fBandwidthMaxDelay = 10.0f;
		uint32_t uWouldBlockBandwidth = 0;
		uint32_t uWouldBlockBytes = 0;
	};

	struct SNetProfilesAutoComplete final : public IConsoleArgumentAutoComplete
	{
		int GetCount(int argumentIndex, const CryStringT<char>& previousCommandLine) const override;
		const char* GetValue(int nIndex, int argumentIndex, const CryStringT<char>& previousCommandLine) const override;
	};

	std::map<CryStringT<char>, SInternetSimProfileEntry> g_profiles;
	SNetProfilesAutoComplete g_netProfilesAutoComplete;

	void TokenizeString(const char* szStr, std::vector<CryStringT<char>>& outVec)
	{
		outVec.clear();
		if (szStr == nullptr || *szStr == '\0')
		{
			return;
		}
		int nStart = 0;
		const CryStringT<char> input(szStr);
		CryStringT<char> token = input.Tokenize("|", nStart);
		while (!token.empty())
		{
			outVec.push_back(token);
			token = input.Tokenize("|", nStart);
		}
	}

	bool CheckArgCount(IConsoleCmdArgs* pArgs, uint32_t minArgs, uint32_t maxAdditionalOptional)
	{
		const uint32_t provided = static_cast<uint32_t>(pArgs->GetArgCount() > 0 ? pArgs->GetArgCount() - 1 : 0);
		if (provided >= minArgs && provided <= minArgs + maxAdditionalOptional)
		{
			return true;
		}
		const char* szCmd = pArgs->GetArg(0);
		if (maxAdditionalOptional == 0)
		{
			CryLogAlways("%s: expected %u arguments, got %u", szCmd, minArgs, provided);
		}
		else
		{
			CryLogAlways("%s: expected %u required and up to another %u optional arguments, got %u in total", szCmd, minArgs, maxAdditionalOptional, provided);
		}
		if (gEnv != nullptr && gEnv->pConsole != nullptr)
		{
			const char* szHelp = gEnv->pConsole->GetCommandHelp(szCmd);
			if (szHelp != nullptr && *szHelp != '\0')
			{
				int nStart = 0;
				const CryStringT<char> helpStr(szHelp);
				CryStringT<char> line = helpStr.Tokenize("\n", nStart);
				while (!line.empty())
				{
					CryLogAlways("%s", line.c_str());
					line = helpStr.Tokenize("\n", nStart);
				}
			}
			else
			{
				CryLogAlways("No help available for %s", szCmd);
			}
		}
		return false;
	}

	bool ParseArg_Bool(const char* szArgument)
	{
		if (szArgument == nullptr || *szArgument == '\0')
		{
			return false;
		}
		char* pEnd = nullptr;
		const long long numericValue = std::strtoll(szArgument, &pEnd, 0);
		if (pEnd != szArgument && *pEnd == '\0')
		{
			return numericValue >= 1;
		}
		CryStackStringT<char, 512> lower(szArgument);
		for (size_t i = 0; i < lower.length(); ++i)
		{
			lower.SetAt(i, static_cast<char>(std::tolower(static_cast<unsigned char>(lower[i]))));
		}
		return std::strcmp(lower.c_str(), "true") == 0
			|| std::strcmp(lower.c_str(), "t") == 0
			|| std::strcmp(lower.c_str(), "yes") == 0
			|| std::strcmp(lower.c_str(), "y") == 0
			|| std::strcmp(lower.c_str(), "on") == 0
			|| std::strcmp(lower.c_str(), "enable") == 0
			|| std::strcmp(lower.c_str(), "enabled") == 0;
	}

	EntityId ParseArg_EntityIdOrName(const char* szArgument)
	{
		if (szArgument == nullptr || *szArgument == '\0')
		{
			return EntityId();
		}
		const uint64_t parsedId = std::strtoull(szArgument, nullptr, 0);
		if (parsedId != 0)
		{
			return EntityId(parsedId);
		}
		if (gEnv != nullptr && gEnv->pEntitySystem != nullptr)
		{
			IEntityPtr pEntity = gEnv->pEntitySystem->FindEntityByName_SlowDebugCodeOnly(szArgument);
			if (pEntity)
			{
				return pEntity->GetId();
			}
		}
		return EntityId();
	}

	std::vector<EntityId> ParseArgs_EntityIdOrNameList(IConsoleCmdArgs* pArgs, size_t startIndex)
	{
		std::vector<EntityId> ids;
		const size_t argCount = static_cast<size_t>(pArgs->GetArgCount());
		for (size_t i = startIndex; i < argCount; ++i)
		{
			const EntityId id = ParseArg_EntityIdOrName(pArgs->GetArg(static_cast<int>(i)));
			if (id != 0)
			{
				ids.push_back(id);
			}
		}
		return ids;
	}

	std::vector<unsigned int> ParseArgs_ConnectionIndex(const char* szArgument)
	{
		std::vector<unsigned int> indices;
		std::vector<CryStringT<char>> tokens;
		TokenizeString(szArgument, tokens);
		for (const CryStringT<char>& token : tokens)
		{
			char* pEnd = nullptr;
			const unsigned long val = std::strtoul(token.c_str(), &pEnd, 0);
			if (pEnd != token.c_str() && val < 0x400)
			{
				indices.push_back(static_cast<unsigned int>(val));
			}
		}
		return indices;
	}

	unsigned int ParseArgs_DumpObjectFlag(IConsoleCmdArgs* pArgs)
	{
		unsigned int flags = 0xFFFFFFFFu;
		const int argCount = pArgs->GetArgCount();
		for (int i = 1; i < argCount; ++i)
		{
			const char* pArg = pArgs->GetArg(i);
			if (pArg == nullptr || (*pArg != '+' && *pArg != '-'))
			{
				continue;
			}
			unsigned int pendingMask = 0;
			bool bEnable = true;
			while (*pArg != '\0')
			{
				const char ch = *pArg;
				switch (ch)
				{
				case '*':
					pendingMask = 0xFFFFFFFFu;
					break;
				case '+':
				case '-':
					if (bEnable)
					{
						flags |= pendingMask;
					}
					else
					{
						flags &= ~pendingMask;
					}
					bEnable = (ch == '+');
					pendingMask = 0;
					break;
				case 'E':
				case 'e':
					pendingMask |= 1u;
					break;
				case 'B':
				case 'b':
					pendingMask |= 2u;
					break;
				case 'V':
				case 'v':
					pendingMask |= 4u;
					break;
				case 'X':
				case 'x':
					pendingMask |= 8u;
					break;
				default:
					CryLogAlways("Unrecognized flag '%c'", static_cast<unsigned int>(static_cast<unsigned char>(ch)));
					break;
				}
				++pArg;
			}
			if (bEnable)
			{
				flags |= pendingMask;
			}
			else
			{
				flags &= ~pendingMask;
			}
		}
		return flags;
	}

	CReplicationModel* GetReplicationModel()
	{
		if (CNetwork::s_pThis == nullptr || CNetwork::s_pThis->m_pReplicationLayer_External == nullptr)
		{
			return nullptr;
		}
		return CNetwork::s_pThis->m_pReplicationLayer_External->GetModel();
	}

	bool ParseTargetViewConnections(IConsoleCmdArgs* pArgs, std::vector<unsigned int>& outIndices)
	{
		if (pArgs->GetArgCount() < 2)
		{
			CryLogAlways("An argument specifying the view to dump from is required. Type any character to dump from all the views");
			return false;
		}
		outIndices = ParseArgs_ConnectionIndex(pArgs->GetArg(1));
		if (outIndices.empty())
		{
			CryLogAlways("Couldn't resolve provided arguments to a specific connection index. Dumping all views.");
		}
		return true;
	}

	void LogInterfaceMap(const char* szLabel, const SInterfaceInfo::TInterfaceMap& interfaces)
	{
		CryLogAlways("%s: %zu", szLabel, interfaces.size());
		for (const eastl::pair<const CryStringT<wchar_t>, eastl::vector<SInterfaceInfo::SInterfaceAddress>>& entry : interfaces)
		{
			CryLogAlways("  %ls: %zu", entry.first.c_str(), entry.second.size());
			for (const SInterfaceInfo::SInterfaceAddress& addr : entry.second)
			{
				const CryStringT<char> addrStr = addr.m_address.ToStringNoPort();
				CryLogAlways("    %s/%u", addrStr.c_str(), static_cast<unsigned int>(addr.m_netMaskBits));
			}
		}
	}

	const SInternetSimProfileEntry* FindInternetSimProfile(ICVar* pVar)
	{
		if (pVar == nullptr)
		{
			return nullptr;
		}
		const char* szName = pVar->GetString();
		if (szName == nullptr || _strcmpi(szName, "<custom values>") == 0)
		{
			return nullptr;
		}
		const std::map<CryStringT<char>, SInternetSimProfileEntry>::const_iterator it = g_profiles.find(CryStringT<char>(szName));
		if (it == g_profiles.end())
		{
			CryLogAlways("Profile '%s' not recognized", szName);
			return nullptr;
		}
		return &it->second;
	}

	void OnDisconnectErrorFilterChanged(ICVar* pVar)
	{
		CNetCVars::TokenizeDisconnectListErrors(pVar->GetString());
	}

	void OnDisconnectInclusionReasonsChanged(ICVar* pVar)
	{
		if (CNetCVars::s_pThis != nullptr)
		{
			TokenizeString(pVar->GetString(), CNetCVars::s_pThis->disconnectReasonIncludeVec);
		}
	}

	void OnDisconnectExclusionReasonsChanged(ICVar* pVar)
	{
		if (CNetCVars::s_pThis != nullptr)
		{
			TokenizeString(pVar->GetString(), CNetCVars::s_pThis->disconnectReasonExcludeVec);
		}
	}

	void CmdNetAddressInfo(IConsoleCmdArgs* pArgs)
	{
		if (!CheckArgCount(pArgs, 1, 0))
		{
			return;
		}
		const char* szTarget = pArgs->GetArg(1);
		const eastl::basic_string_view<char> targetView(szTarget != nullptr ? szTarget : "");
		const TAddressInfoResult result = AddressInfoFromName(targetView);
		if (!result)
		{
			const EAddressInfoError err = result.GetError();
			CryLogAlways("Name resolution for %s failed with error: %d %s", szTarget, static_cast<int>(err), AddressInfoErrorToString(err));
			return;
		}
		const SAddressInfo& info = result.GetValue();
		CryLogAlways("%s resolved to %zu addresses", szTarget, info.m_addresses.size());
		for (const CNetAddress& addr : info.m_addresses)
		{
			CryLogAlways("  %s", addr.ToString().c_str());
		}
	}

	void CmdNetHostname(IConsoleCmdArgs*)
	{
		const SHostname host = Hostname();
		CryLogAlways("Hostname: %s", host.m_hostname.c_str());
		CryLogAlways("Canonical name: %s", host.m_canonicalName.c_str());
	}

	void CmdNetInterfaceInfo(IConsoleCmdArgs*)
	{
		const SInterfaceInfo info = InterfaceInfo();
		LogInterfaceMap("loopback interfaces", info.m_loopbackInterfaces);
		LogInterfaceMap("private interfaces", info.m_privateInterfaces);
		LogInterfaceMap("public interfaces", info.m_publicInterfaces);
		CryLogAlways("IPv6 Supported: %s", info.m_hasIpv6Support ? "Yes" : "No");
	}

	int SNetProfilesAutoComplete::GetCount(int, const CryStringT<char>&) const
	{
		return static_cast<int>(g_profiles.size());
	}

	const char* SNetProfilesAutoComplete::GetValue(int nIndex, int, const CryStringT<char>&) const
	{
		int current = 0;
		for (const std::pair<const CryStringT<char>, SInternetSimProfileEntry>& entry : g_profiles)
		{
			if (current == nIndex)
			{
				return entry.first.c_str();
			}
			++current;
		}
		return nullptr;
	}
}

CNetCVars* CNetCVars::s_pThis = nullptr;

CNetCVars::CNetCVars()
	: net_thread_tick_milliseconds(15)
	, net_default_socket_port_service(12200)
	, net_default_socket_port_client(64090)
	, net_default_socket_port_server(12300)
	, net_chan_connection_resend_timeout(0.4f)
	, net_chan_inactivity_timeout(30.0f)
	, net_chan_keepalive_timeout(0.4f)
	, net_chan_disconnect_timeout(5.0f)
	, net_chan_disconnect_resend_rtt(2.0f)
	, net_chan_disconnect_resend_min_timeout(0.05f)
	, net_chan_disconnect_resend_max_timeout(0.4f)
	, net_chan_ping_timeout(1.0f)
	, net_chan_ping_timeout_initial(0.1f)
	, net_sim_loadprofiles(nullptr)
	, net_sim_send(nullptr)
	, net_sim_recv(nullptr)
	, net_sim_send_lag_min(0.0f)
	, net_sim_send_lag_max(0.0f)
	, net_sim_send_lag_mode(0)
	, net_sim_send_lag_cycle(250)
	, net_sim_send_loss_rate(0.0f)
	, net_sim_send_loss_burst(0)
	, net_sim_send_bandwidth_limit(0)
	, net_sim_send_bandwidth_max_delay(10.0f)
	, net_sim_send_wouldblock_bandwidth(0)
	, net_sim_send_wouldblock_bytes(0)
	, net_sim_recv_lag_min(0.0f)
	, net_sim_recv_lag_max(0.0f)
	, net_sim_recv_lag_mode(0)
	, net_sim_recv_lag_cycle(250)
	, net_sim_recv_loss_rate(0.0f)
	, net_sim_recv_loss_burst(0)
	, net_sim_recv_bandwidth_limit(0)
	, net_sim_recv_bandwidth_max_delay(10.0f)
	, net_bandwidthMaxIntervalSeconds(1.0f)
	, net_compress_packets(1)
	, net_compress_packet_threshold(30)
	, net_compress_analytics_interval(120.0f)
	, net_connection_version_check(1)
	, net_context_establisher_warn_seconds(60.0f)
	, net_context_establisher_error_seconds(960.0f)
	, net_context_establisher_seeding_error_seconds(300.0f)
	, net_context_establisher_populate_error_seconds(960.0f)
	, net_force_cet_crash_on_failure(0)
	, net_force_cet_failure_name(nullptr)
	, net_disconnection_info_errors(nullptr)
	, net_disconnection_info_inclusion_reasons(nullptr)
	, net_disconnection_info_exclusion_reasons(nullptr)
	, net_disconnection_info_action_server(0)
	, net_disconnection_info_action_client(0)
	, net_disconnection_info_remote_filter(-1)
	, net_packet_analytics_update_interval(30.0f)
	, net_packet_analytics_max_ranks(5)
	, net_analytics_replicated_entity_properties_interval(30.0f)
	, net_dbg_forceSocketSendFail(0)
	, net_dbg_forceSocketRecvFail(0)
	, net_max_wait_for_incoming_connection(180.0f)
	, net_debug_critical_on_invalid_layout(0)
	, net_debug_validate_async_spawns_completed(1)
	, net_debug_network_spawn_batch(0)
	, net_debug_star_hash(0)
	, net_star_hash_support_tag_culling(0)
	, net_star_hash_query_run_on_multiple_cores(1)
	, net_star_hash_use_dynamic_object_culling(1)
	, net_star_hash_track_and_dump_dynamic_objects(0)
	, net_star_hash_max_dynamic_objects_streaming_radius(500.0f)
	, net_star_hash_prevent_dynamic_objects_chaining(0)
	, net_star_hash_use_instance_culling(1)
	, net_star_hash_container_reserve_mb(128)
	, net_debug_netbindbatches(0)
	, net_authoritative_unstreamables_enabled(1)
	, net_server_clock_wait(720.0f)
	, net_view_create_player_bubble_wait(720.0f)
	, net_view_grant_player_owned_tokens_wait_seconds(720.0f)
	, net_shard_info_wait(120.0f)
	, net_solar_system_wait_seconds(720.0f)
	, net_setup_territories_wait_seconds(720.0f)
	, net_star_hash_crash_on_refcount_fail(0)
	, net_view_solar_system_init_wait_seconds(720.0f)
	, net_use_persistent_instanced_interior_spawning(1)
	, net_current_solar_system_wait_seconds(720.0f)
	, net_view_max_location_resolve_backoff_seconds(20.0f)
	, net_territory_assignment_wait_seconds(30.0f)
	, net_verify_mesh_ready_wait_seconds(120.0f)
	, net_shard_activate_max_retries(10)
	, net_shard_activate_backoff(1.0f)
	, net_class_registry_wait(960.0f)
	, net_streamable_entities_wait(720.0f)
	, net_document_service_wait(720.0f)
	, net_document_service_retry_delay(50.0f)
	, net_document_service_retries(5)
	, net_init_entity_class_registry_wait(720.0f)
	, net_query_entity_class_registry_wait(720.0f)
	, net_enable_streamable_streaming_root_parents(0)
	, net_debug_repeat_binds(0)
	, net_debug_repeat_unbinds(0)
	, net_heartbeat_serverSendRateSec(30)
	, net_heartbeat_clientSendRateSec(30)
	, net_assert_zero_bit_serialized_variables(1)
	, net_entity_graph_reject_malformed_ocs(2)
	, net_enable_persistence_prototype_write(1)
	, net_disable_cross_shard_stow(0)
	, net_entity_graph_query_retries(5)
	, net_entity_graph_query_zone_flush_limit(500)
	, net_entity_graph_query_streaming_batchsize(15000)
	, net_entity_graph_query_parallel_processing_queue_count(4)
	, net_entity_graph_query_parallel_processing_kick_multiplier(10)
	, net_entity_graph_query_response_processing_max_seconds(0.01f)
	, net_entity_graph_query_universe_unstreamables_deadline(0.0f)
	, net_entity_graph_query_zone_hosts_deadline(600.0f)
	, net_entity_graph_query_streaming_group_deadline(0.0f)
	, net_entity_graph_stow_bury_expiry(300.0f)
	, net_entity_graph_stow_bury_deadline(500.0f)
	, net_entity_graph_bury_use_partitioning_key(1)
	, net_entity_graph_bury_retries(10)
	, net_entity_graph_bury_retry_not_found(5)
	, net_entity_graph_bury_retry_failed_precondition(5)
	, net_entity_graph_stow_retries(50)
	, net_entity_graph_stow_retry_not_found(5)
	, net_entity_graph_stow_retry_failed_precondition(5)
	, net_entity_graph_write_per_entity_partition_keys(1)
	, net_entity_graph_write_debug(0)
	, net_entity_graph_write_debug_leak_override(-1.0f)
	, net_entity_graph_write_sequence_debug_check_interval(120.0f)
	, net_entity_graph_write_use_mean_lag(0)
	, net_entity_graph_write_resend_interval(60.0f)
	, net_entity_graph_write_expiry_interval(55.0f)
	, net_entity_graph_write_rate_multiplicative_decrease(0.8f)
	, net_entity_graph_write_rate_additive_increase(15.0f)
	, net_entity_graph_write_max_queued(100)
	, net_entity_graph_write_speed_blend(0.2f)
	, net_entity_graph_write_rate_min_update_interval_seconds(4.5f)
	, net_entity_graph_write_rate_max_consumer_lag_seconds(10.0f)
	, net_entity_graph_recently_removed_entities_buffer_size(2048)
	, net_entity_graph_stream_writer_num_streams(nullptr)
	, net_entity_graph_stream_writer_report_metrics(nullptr)
	, net_entity_graph_stream_writer_reconnect_min(nullptr)
	, net_entity_graph_stream_writer_reconnect_max(nullptr)
	, net_enable_new_player_unstow_flow(0)
	, net_streaming_radius_default(100.0f)
	, net_force_stream_in_mission_entities(1)
	, net_unstreamable_binds_group_size(50)
	, net_unstreamable_binds_timeslice(0.0025f)
	, net_max_parallel_async_to_game_queues(0)
	, net_tokens_assume_authority_owner(1)
	, net_use_territory_manager(0)
	, net_territory_register_server_only_on_ready_for_streaming(1)
	, net_territory_ignore_unit_claim_labels(0)
	, net_enable_load_cost_calculation(0)
	, net_test_msg_bandwidth_limit(0)
	, net_test_msg_min_size(10)
	, net_test_msg_max_size(20)
	, net_test_msg_reliable(0)
	, net_properties_epsilon_position(0.0f)
	, net_properties_epsilon_radians(0.0f)
	, net_properties_epsilon_scale(0.0f)
	, net_properties_epsilon_radius(0.0f)
	, net_properties_insane_radius_min_change(400000.0f)
	, net_properties_insane_radius_min_percentage_change(10.0f)
	, net_properties_insane_radius_ignore(1)
	, net_end_frame_mode(1)
	, net_force_write_messages(0)
{
	CRY_ASSERT(!s_pThis);
	s_pThis = this;

	IConsole* pConsole = gEnv != nullptr ? gEnv->pConsole : nullptr;
	if (pConsole == nullptr)
	{
		return;
	}

	pConsole->Register("net_thread_tick_milliseconds", &net_thread_tick_milliseconds, net_thread_tick_milliseconds, 0, "Time between successive locked updates on the network thread", nullptr);
	pConsole->Register("net_bandwidthMaxIntervalSeconds", &net_bandwidthMaxIntervalSeconds, net_bandwidthMaxIntervalSeconds, 0x4, "Maximum age in seconds of packets that will be used when calculating bandwidth", nullptr);
	pConsole->Register("net_chan_connection_resend_timeout", &net_chan_connection_resend_timeout, net_chan_connection_resend_timeout, 0, "Time in seconds between connection request packets", nullptr);
	const float inactivityDefault = (gEnv->pSystem != nullptr && gEnv->pSystem->IsDevMode()) ? 0.0f : net_chan_inactivity_timeout;
	pConsole->Register("net_chan_inactivity_timeout", &net_chan_inactivity_timeout, inactivityDefault, 0x80, "Sets how many seconds a channel will stay alive for without receiving any packets", nullptr);
	pConsole->Register("net_chan_keepalive_timeout", &net_chan_keepalive_timeout, net_chan_keepalive_timeout, 0x80, "Time in seconds between keepalive packets", nullptr);
	pConsole->Register("net_chan_disconnect_timeout", &net_chan_disconnect_timeout, net_chan_disconnect_timeout, 0x80, "Graceful disconnection timeout in seconds", nullptr);
	pConsole->Register("net_chan_disconnect_resend_rtt", &net_chan_disconnect_resend_rtt, net_chan_disconnect_resend_rtt, 0x80, "How many Round-Trip Times to wait before resending a disconnection packet", nullptr);
	pConsole->Register("net_chan_disconnect_resend_min_timeout", &net_chan_disconnect_resend_min_timeout, net_chan_disconnect_resend_min_timeout, 0x80, "Minimum seconds to wait before resending a disconnection packet", nullptr);
	pConsole->Register("net_chan_disconnect_resend_max_timeout", &net_chan_disconnect_resend_max_timeout, net_chan_disconnect_resend_max_timeout, 0x80, "Maximum seconds to wait before resending a disconnection packet", nullptr);
	pConsole->Register("net_chan_ping_timeout", &net_chan_ping_timeout, net_chan_ping_timeout, 0x80, "Time in seconds between ping packets", nullptr);
	pConsole->Register("net_chan_ping_timeout_initial", &net_chan_ping_timeout_initial, net_chan_ping_timeout_initial, 0x80, "Time in seconds between ping packets, during initial startup of a connection", nullptr);
	pConsole->Register("net_sim_send_lag_min", &net_sim_send_lag_min, net_sim_send_lag_min, 0, "Minimum simulated latency on send (ms)", CNetCVars::ResetSendProfile);
	pConsole->Register("net_sim_send_lag_max", &net_sim_send_lag_max, net_sim_send_lag_max, 0, "Maximum simulated latency on send (ms)", CNetCVars::ResetSendProfile);
	pConsole->Register("net_sim_send_lag_mode", &net_sim_send_lag_mode, net_sim_send_lag_mode, 0, "Mode for generating simulated latency on send\n0=constant\n1=square\n2=rising ramp\n3=falling ramp\n4=sine wave\n5=uniform random\n6=normal random\n7=lognormal random", CNetCVars::ResetSendProfile);
	pConsole->Register("net_sim_send_lag_cycle", &net_sim_send_lag_cycle, net_sim_send_lag_cycle, 0, "How long a simulated latency generation cycle lasts on send (number of packets)", CNetCVars::ResetSendProfile);
	pConsole->Register("net_sim_send_loss_rate", &net_sim_send_loss_rate, net_sim_send_loss_rate, 0, "Target simulated packet loss (%)", CNetCVars::ResetSendProfile);
	pConsole->Register("net_sim_send_loss_burst", &net_sim_send_loss_burst, net_sim_send_loss_burst, 0, "Average simulated packet loss burst length on send (number of packets)", CNetCVars::ResetSendProfile);
	pConsole->Register("net_sim_send_bandwidth_limit", &net_sim_send_bandwidth_limit, net_sim_send_bandwidth_limit, 0, "Bandwidth limit on send (bits per second)", CNetCVars::ResetSendProfile);
	pConsole->Register("net_sim_send_bandwidth_max_delay", &net_sim_send_bandwidth_max_delay, net_sim_send_bandwidth_max_delay, 0, "Maximum delay on send caused by bandwidth limit before packet loss (seconds)", CNetCVars::ResetSendProfile);
	pConsole->Register("net_sim_send_wouldblock_bandwidth", &net_sim_send_wouldblock_bandwidth, net_sim_send_wouldblock_bandwidth, 0, "Bandwidth at which the simulated socket send buffer is drained (bits per second)", CNetCVars::ResetSendProfile);
	pConsole->Register("net_sim_send_wouldblock_bytes", &net_sim_send_wouldblock_bytes, net_sim_send_wouldblock_bytes, 0, "Maximum size of the simulated socket send buffer (bytes)", CNetCVars::ResetSendProfile);
	pConsole->Register("net_sim_recv_lag_min", &net_sim_recv_lag_min, net_sim_recv_lag_min, 0, "Minimum simulated latency on recv (ms)", CNetCVars::ResetRecvProfile);
	pConsole->Register("net_sim_recv_lag_max", &net_sim_recv_lag_max, net_sim_recv_lag_max, 0, "Maximum simulated latency on recv (ms)", CNetCVars::ResetRecvProfile);
	pConsole->Register("net_sim_recv_lag_mode", &net_sim_recv_lag_mode, net_sim_recv_lag_mode, 0, "Mode for generating simulated latency on recv\n0=constant\n1=square\n2=rising ramp\n3=falling ramp\n4=sine wave\n5=uniform random\n6=normal random\n7=lognormal random", CNetCVars::ResetRecvProfile);
	pConsole->Register("net_sim_recv_lag_cycle", &net_sim_recv_lag_cycle, net_sim_recv_lag_cycle, 0, "How long a simulated latency generation cycle lasts on recv (number of packets)", CNetCVars::ResetRecvProfile);
	pConsole->Register("net_sim_recv_loss_rate", &net_sim_recv_loss_rate, net_sim_recv_loss_rate, 0, "Target simulated packet loss (%)", CNetCVars::ResetRecvProfile);
	pConsole->Register("net_sim_recv_loss_burst", &net_sim_recv_loss_burst, net_sim_recv_loss_burst, 0, "Average simulated packet loss burst length on recv (number of packets)", CNetCVars::ResetRecvProfile);
	pConsole->Register("net_sim_recv_bandwidth_limit", &net_sim_recv_bandwidth_limit, net_sim_recv_bandwidth_limit, 0, "Bandwidth limit on recv (bits per second)", CNetCVars::ResetSendProfile);
	pConsole->Register("net_sim_recv_bandwidth_max_delay", &net_sim_recv_bandwidth_max_delay, net_sim_recv_bandwidth_max_delay, 0, "Maximum delay on recv caused by bandwidth limit before packet loss (seconds)", CNetCVars::ResetSendProfile);

	net_sim_loadprofiles = pConsole->RegisterString("net_sim_loadprofiles", "/Scripts/Network/InternetSimulator.xml", 0x4, "", CNetCVars::OnInternetSimLoadProfiles);
	if (net_sim_loadprofiles != nullptr)
	{
		OnInternetSimLoadProfiles(net_sim_loadprofiles);
	}

	net_sim_send = pConsole->RegisterString("net_sim_send", "off", 0, "Set net_sim_send_xxxx cvars according to a profile in the XML file given by net_sim_loadprofiles", CNetCVars::OnInternetSimSendProfileChange);
	if (net_sim_send != nullptr)
	{
		OnInternetSimSendProfileChange(net_sim_send);
		pConsole->RegisterAutoComplete("net_sim_send", &g_netProfilesAutoComplete);
	}

	const char* szDefaultRecvProfile = ((gEnv->bDedicated && !gEnv->bIsService) || gEnv->bClient) ? "dev" : "off";
	net_sim_recv = pConsole->RegisterString("net_sim_recv", szDefaultRecvProfile, 0, "Set net_sim_recv_xxxx cvars according to a profile in the XML file given by net_sim_loadprofiles", CNetCVars::OnInternetSimRecvProfileChange);
	if (net_sim_recv != nullptr)
	{
		OnInternetSimRecvProfileChange(net_sim_recv);
		pConsole->RegisterAutoComplete("net_sim_recv", &g_netProfilesAutoComplete);
	}

	pConsole->Register("net_default_socket_port_service", &net_default_socket_port_service, net_default_socket_port_service, 0x10000000, "The default port that will be used for services. (Unless overridden by default_bind_port)", nullptr);
	pConsole->Register("net_default_socket_port_server", &net_default_socket_port_server, net_default_socket_port_server, 0x10000000, "The default port that will be used for game servers. (Unless overridden by default_bind_port)", nullptr);
	pConsole->Register("net_default_socket_port_client", &net_default_socket_port_client, net_default_socket_port_client, 0x10000000, "The default port that will be used for clients. (Unless overridden by default_bind_port)", nullptr);

	pConsole->AddCommand("net_debug_rebind_entity", CNetCVars::DebugRebindEntity, 0x10000200, "Forcibly rebind the target entity to the current client/server view.\nIf called without parameters the command will attempt to use the local player entity id. Calling this on a server that does not have a game view - such as the hybrid service - will result in failure.\nUsage: net_debug_rebind_entity [EntityId]", false);
	pConsole->AddCommand("net_dump_object_state", CNetCVars::DumpModel, 0x10000400, "Dump network replicated entities to output\nUsage: net_dump_object_state [<entity id>|<flags>]*\n<entity id>: Filter output to only entities of supplied id. Multiple id arguments are allowed\n<flags>: Use '+'/'-' followed by combinations of the following flags to enable/disable them (all on by default):\n  * = all flags\n  e = badly bound\n  b = show bind state\n  a = show authority\n  v = show bound views\n  x = show totals\n  e.g. +eba \n", false);
	pConsole->AddCommand("net_dump_replicated_entities_to_file", CNetCVars::DumpReplicatedEntitiesToFile, 0, "Dump all network replicated entities and their detailed data to a CSV file in the user folder", false);
	pConsole->AddCommand("net_dump_connections", CNetCVars::DumpConnections, 0x10000404, "Dump current network connections to output\nUsage: net_dump_connections\n", false);
	pConsole->AddCommand("net_dump_players", CNetCVars::DumpPlayers, 0x10000404, "Dump connected players that own an entity to output\nUsage: net_dump_players\n", false);
	pConsole->AddCommand("net_dump_territories", CNetCVars::DumpTerritories, 0x10000404, "Dump existing territories status to output\nUsage: net_dump_territories\n", false);
	pConsole->AddCommand("net_dump_current_territory", CNetCVars::DumpCurrentTerritory, 0x10000404, "Dump the current territory to which the specified entity belongs to output\nUsage: net_dump_current_territory <entity id>\n", false);
	pConsole->AddCommand("net_dump_serialized_variable_stats", CNetCVars::DumpSerializedVariableStats, 0x10000404, "Dump serialized variable statistics to output\nUsage: net_dump_serialized_variable_stats[<entity id>]\n<entity id>: Filter output to only entities of supplied id. Multiple id arguments are allowed\n", false);
	pConsole->AddCommand("net_dump_replicated_entity_class_registry", CNetCVars::DumpReplicatedEntityClassRegistry, 0x10000404, "Dump the replicated entity class registry to the output in sorted order.\nUsage: net_dump_replicated_entity_class_registry [<class CRC>|<class name>]*\n[<class CRC>|<class name>]: Filter output to only classes of supplied <CRCs>|<names>. Multiple <CRC>|<name> arguments are allowed\n", false);
	pConsole->AddCommand("net_dump_views_info", CNetCVars::DumpViewsInfo, 0x10000404, "Dump view information this includes the remoteHostType, channelName, playerGeid, connectionIndex, networkNodeId\nUsage: net_dump_views_info <(bool)filterOutClients|entity ids>*\n<bool>: Boolean if true this filters out all client views*\n<entity ids>: Filter the views by the client player entity id. Multiple player ids are allowed.\n", false);
	pConsole->AddCommand("net_dump_object_view", CNetCVars::DumpViews, 0x10000404, "Dump network replicated entity views to output\nUsage: net_dump_object_view <connection index> [<entity ids>] [<flags>]*\n<connection index>: \"all\"|(<connection index>[\"|\"<connection index>]+). Filter output to only specific views associated with the given connection indices (mandatory argument)\n<entity id>: Filter output to only entities of supplied id. Multiple id arguments are allowed.\n<flags>: Use '+'/'-' followed by combinations of the following flags to enable/disable them (all on by default):\n  * = all flags\n  e = badly bound\n  b = show bind state\n  a = show authority\n  v = show bound views\n  x = show totals\n  e.g. +eba \n", false);
	pConsole->AddCommand("net_dump_view_serialized_variable_stats", CNetCVars::DumpViewSerializedVariableStats, 0x10000404, "Dump views serialized variable statistics to output\nUsage: net_dump_view_serialized_variable_stats <connection index> [<entity ids>]\n<connection index>: \"all\"|(<connection index>[\"|\"<connection index>]+). Filter output to only specific views associated with the given connection indices (mandatory argument)\n<entity id>: Filter output to only entities of supplied id. Multiple id arguments are allowed.\n", false);
	pConsole->AddCommand("net_dump_view_replicated_entity_class_total", CNetCVars::DumpViewReplicatedEntityClassTotals, 0x10000404, "Dump the views replicated entity class total to the output in sorted order.\nUsage: net_dump_view_replicated_entity_class_total <connection index>\n<connection index>: \"all\"|(<connection index>[\"|\"<connection index>]+). Filter output to only specific views associated with the given connection indices (mandatory argument)\n", false);
	pConsole->AddCommand("net_dump_replicated_entity_hierarchy", CNetCVars::DumpReplicatedEntityHierarchy, 0x10000404, "Dump the replicated entity hierarchy from specified entity to universe root\nUsage: net_dump_replicated_entity_hierarchy [<entity id>|<entity name>]*\n", false);
	pConsole->AddCommand("net_dump_error_strings", CNetCVars::DumpErrorStringsToCSV, 0x4, "Dump disconnection error codes & strings (default:all) with an entry in StarWords to the CSV file at DISCONNECTION_ERROR_STRING_CSV_FILE_PATH.\nFields will be separated by a given character (default:semicolon).\nUsage: net_dump_error_strings [start error code] [end error code] [separator]\n", false);
	pConsole->AddCommand("net_dump_entity_id_distribution", CNetCVars::DumpEntityIdDistribution, 0x4, "Dump statistical information about the distribution of entity ids currently in the Replication Layer\nUsage: net_dump_entity_id_distribution [run/gap length bucket size]\n", false);
	pConsole->AddCommand("net_dump_replicated_entity_hierarchy_state", CNetCVars::DumpReplicatedEntityHierarchyState, 0x10000404, "Dump the replicated entity hierarchy from specified entity to universe root\nAdditonally dumps the Entity System state and Network Object state of each entity found in the hierarchy\nUsage: net_dump_replicated_entity_hierarchy_state [<entity id>|<flags>]*\n<flags>: Use '+'/'-' followed by combinations of the following flags to enable/disable them (all on by default):\n  * = all flags\n  e = badly bound\n  b = show bind state\n  a = show authority\n  v = show bound views\n  x = show totals\n  e.g. +eba \n", false);
	pConsole->AddCommand("net_read_territories_configuration", CNetCVars::ReadTerritoriesConfigurationFile, 0x10000404, "Read a territory distribution config from the XML file specified by network.territories.config_file\nUsage: net_read_territories_configuration\n", false);
	pConsole->AddCommand("net_write_territories_configuration", CNetCVars::WriteTerritoriesConfigurationFile, 0x10000404, "Dump the current territories distribution or a simulated one to an XML file\nUsage: net_write_territories_configuration [<group count>] [<mode>]\n<group count>: If specified, runs a simulated territory distribution with the specified amount of groups\n<mode>: If specified, select one of the following mode: 2=SolarSystems, 3=UnstreamableZoneHosts, 4=PlanetsAndMoons (default), 5=ZoneHosts", false);
	pConsole->AddCommand("start_dummy_servers", CNetCVars::StartDummyServers, 0x4, "Start a specified amount of dummy servers, used for testing\nUsage: start_dummy_servers <count>", false);
	pConsole->AddCommand("net_force_entity_authority", CNetCVars::ForceEntityAuthority, 0x4, "Manually change the authority of an entity to the specified server view. The entity needs to be already streamed in that view.\nUsage: net_force_entity_authority <entity id> <connection id>\n", false);

	pConsole->Register("net_compress_packets", &net_compress_packets, net_compress_packets, 0x80, "enable/disable packet compression", nullptr);
	pConsole->Register("net_compress_packet_threshold", &net_compress_packet_threshold, net_compress_packet_threshold, 0x80, "size at which the packet will be compressed (in bytes)", nullptr);
	pConsole->Register("net_compress_analytics_interval", &net_compress_analytics_interval, net_compress_analytics_interval, 0x80, "Time in seconds between successive Net.Packet.Compression and Net.Packet.Decompression analytics events", nullptr);
	pConsole->Register("net_connection_version_check", &net_connection_version_check, net_connection_version_check, 0x4, "Enable/disable client build version checking on connection, 0=disable", nullptr);
	pConsole->Register("net_context_establisher_warn_seconds", &net_context_establisher_warn_seconds, net_context_establisher_warn_seconds, 0x80, "time in seconds a context establisher task needs to run between warnings", nullptr);
	pConsole->Register("net_context_establisher_error_seconds", &net_context_establisher_error_seconds, net_context_establisher_error_seconds, 0x80, "maximum time in seconds a context establisher task is allowed to run before failing", nullptr);
	pConsole->Register("net_context_establisher_seeding_error_seconds", &net_context_establisher_seeding_error_seconds, net_context_establisher_seeding_error_seconds, 0x80, "maximum time in seconds a context establisher task during eCVS_Seeding is allowed to run before failing", nullptr);
	pConsole->Register("net_context_establisher_populate_error_seconds", &net_context_establisher_populate_error_seconds, net_context_establisher_populate_error_seconds, 0x80, "maximum time in seconds a context establisher task during eCVS_Populate is allowed to run before failing", nullptr);
	pConsole->Register("net_force_cet_crash_on_failure", &net_force_cet_crash_on_failure, net_force_cet_crash_on_failure, 0x10000000, "CigCritical on any CET failure", nullptr);
	pConsole->Register("net_force_cet_failure_name", &net_force_cet_failure_name, net_force_cet_failure_name, 0x10000000, "Force CET failure of choice", nullptr);
	pConsole->Register("net_packet_analytics_update_interval", &net_packet_analytics_update_interval, net_packet_analytics_update_interval, 0x80, "Update interval (in seconds) for packet analytics", nullptr);
	pConsole->Register("net_packet_analytics_max_ranks", &net_packet_analytics_max_ranks, net_packet_analytics_max_ranks, 0x80, "Max ranks to include in packet analytics", nullptr);
	pConsole->Register("net_analytics_replicated_entity_properties_interval", &net_analytics_replicated_entity_properties_interval, net_analytics_replicated_entity_properties_interval, 0x80, "Update interval (in seconds) for replicated entity properties analytics", nullptr);

	pConsole->Register("net_disconnection_info_errors", &net_disconnection_info_errors, net_disconnection_info_errors, 0x80, "Disconnection error numbers to include. List and separate them with |", OnDisconnectErrorFilterChanged);
	TokenizeDisconnectListErrors(net_disconnection_info_errors);
	pConsole->Register("net_disconnection_info_inclusion_reasons", &net_disconnection_info_inclusion_reasons, net_disconnection_info_inclusion_reasons, 0x80, "Strings and substrings to search for in the reason of the disconnection error. List and separate them with |", OnDisconnectInclusionReasonsChanged);
	TokenizeString(net_disconnection_info_inclusion_reasons, disconnectReasonIncludeVec);
	pConsole->Register("net_disconnection_info_exclusion_reasons", &net_disconnection_info_exclusion_reasons, net_disconnection_info_exclusion_reasons, 0x80, "Strings and substrings to exclude when searching the reason for the disconnection error. List and separate them with |", OnDisconnectExclusionReasonsChanged);
	TokenizeString(net_disconnection_info_exclusion_reasons, disconnectReasonExcludeVec);

	pConsole->Register("net_disconnection_info_action_server", &net_disconnection_info_action_server, net_disconnection_info_action_server, 0x4, "Action to take if disconnection occurs on server (0 = Do Nothing, 1 = cigError, 2 = CryFatalError", nullptr);
	pConsole->Register("net_disconnection_info_action_client", &net_disconnection_info_action_client, net_disconnection_info_action_client, 0x80, "Action to take if disconnection occurs on client (0 = Do Nothing, 1 = cigError, 2 = CryFatalError", nullptr);
	pConsole->Register("net_disconnection_info_remote_filter", &net_disconnection_info_remote_filter, net_disconnection_info_remote_filter, 0x80, "<0 = Don't take action on disconnects that were sent from a remote source, 0 = take action on all disconnects whether they originated locally or from a remote source, >0 = Only take action on disconnects that were sent from a remote source", nullptr);
	pConsole->Register("net_dbg_forceSocketSendFail", &net_dbg_forceSocketSendFail, net_dbg_forceSocketSendFail, 0, "If != 0, generate a socket error on the next packet send. Error generated is the value supplied.", nullptr);
	pConsole->Register("net_dbg_forceSocketRecvFail", &net_dbg_forceSocketRecvFail, net_dbg_forceSocketRecvFail, 0, "If != 0, generate a socket error on the next packet recv. Error generated is the value supplied.", nullptr);
	pConsole->Register("net_heartbeat_serverSendRateSec", &net_heartbeat_serverSendRateSec, net_heartbeat_serverSendRateSec, 0x4, "Send rate for analytics events to track the health of the server network layer", nullptr);
	pConsole->Register("net_heartbeat_clientSendRateSec", &net_heartbeat_clientSendRateSec, net_heartbeat_clientSendRateSec, 0x80, "Send rate for analytics events to track the health of the client network layer", nullptr);
	const float maxWaitDefault = ((gEnv->pSystem != nullptr && gEnv->pSystem->IsDevMode()) || (CryGetIMemoryManager() != nullptr && CryGetIMemoryManager()->IsUsePageHeap())) ? 0.0f : net_max_wait_for_incoming_connection;
	pConsole->Register("net_max_wait_for_incoming_connection", &net_max_wait_for_incoming_connection, maxWaitDefault, 0x8, "Number of seconds before the server will give up on an incoming connection", nullptr);
	pConsole->Register("net_debug_critical_on_invalid_layout", &net_debug_critical_on_invalid_layout, net_debug_critical_on_invalid_layout, 0, "When non zero the server will report a Critical instead of an error when detecting an invalid change layout", nullptr);
	pConsole->Register("net_debug_validate_async_spawns_completed", &net_debug_validate_async_spawns_completed, net_debug_validate_async_spawns_completed, 0x4, "StarNetwork : Enable validation for async spawns completed messages on servers", nullptr);
	pConsole->Register("net_debug_network_spawn_batch", &net_debug_network_spawn_batch, net_debug_network_spawn_batch, 0x4, "StarNetwork : Enable debug logs for network spawn batches", nullptr);
	pConsole->Register("net_debug_star_hash", &net_debug_star_hash, net_debug_star_hash, 0x4, "StarNetwork : Enable debug logs for network star hash", nullptr);
	pConsole->Register("net_star_hash_support_tag_culling", &net_star_hash_support_tag_culling, net_star_hash_support_tag_culling, 0x4, "StarNetwork : Allow to Tags for culling operation", nullptr);
	pConsole->Register("net_star_hash_query_run_on_multiple_cores", &net_star_hash_query_run_on_multiple_cores, net_star_hash_query_run_on_multiple_cores, 0x4, "StarNetwork : Allow to run the star hash spatial queries on multiple cores", nullptr);
	pConsole->Register("net_star_hash_use_dynamic_object_culling", &net_star_hash_use_dynamic_object_culling, net_star_hash_use_dynamic_object_culling, 0x4, "StarNetwork : Use special Culling mode for dynamic objects to stream in all overlapping objects", nullptr);
	pConsole->Register("net_star_hash_track_and_dump_dynamic_objects", &net_star_hash_track_and_dump_dynamic_objects, net_star_hash_track_and_dump_dynamic_objects, 0x4, "StarNetwork : Track and dump streaming information for all dynamic objects across all bubbles encountered during a single query.", nullptr);
	pConsole->Register("net_star_hash_max_dynamic_objects_streaming_radius", &net_star_hash_max_dynamic_objects_streaming_radius, net_star_hash_max_dynamic_objects_streaming_radius, 0x4, "StarNetwork : Set the limit on the radius used by dynamic objects to stream in nearby objects. (0 = no limits)", nullptr);
	pConsole->Register("net_star_hash_prevent_dynamic_objects_chaining", &net_star_hash_prevent_dynamic_objects_chaining, net_star_hash_prevent_dynamic_objects_chaining, 0x4, "StarNetwork : Prevent dynamic objects from streaming in other dynamic objects that are not within any streaming bubbles.", nullptr);
	pConsole->Register("net_star_hash_use_instance_culling", &net_star_hash_use_instance_culling, net_star_hash_use_instance_culling, 0x4, "StarNetwork : Prevent instanced objects from streaming in unless specifically added to a streaming bubbles.", nullptr);
	pConsole->Register("net_star_hash_container_reserve_mb", &net_star_hash_container_reserve_mb, net_star_hash_container_reserve_mb, 0x2004, "StarNetwork : Reserved memory in MB for each streaming group host container (default: 128 MB = ~873K entities, previous: 16 MB = 110K entities). REQUIRES RESTART: This value is only read at container creation during startup.", nullptr);
	pConsole->Register("net_debug_netbindbatches", &net_debug_netbindbatches, net_debug_netbindbatches, 0x10000000, "0: no debug.  1: modest debug logs  2: verbose logging", nullptr);
	pConsole->Register("net_authoritative_unstreamables_enabled", &net_authoritative_unstreamables_enabled, net_authoritative_unstreamables_enabled, 0x2004, "Default behavior is to allow unstreamable entities to have authority 0: Enable extra checks for unstreamable entities", nullptr);
	pConsole->Register("net_star_hash_crash_on_refcount_fail", &net_star_hash_crash_on_refcount_fail, net_star_hash_crash_on_refcount_fail, 0x10000004, "StarNetwork : Crashes the game/service when an invalid refcount is detected to help debug.", nullptr);
	pConsole->Register("net_debug_repeat_binds", &net_debug_repeat_binds, net_debug_repeat_binds, 0x10000000, "Debug repeated unbind/rebind pattern for bind batches", nullptr);
	pConsole->Register("net_debug_repeat_unbinds", &net_debug_repeat_unbinds, net_debug_repeat_unbinds, 0x10000000, "Debug repeated rebind/unbind pattern for unbind batches", nullptr);
	pConsole->Register("net_assert_zero_bit_serialized_variables", &net_assert_zero_bit_serialized_variables, net_assert_zero_bit_serialized_variables, 0x80, "0 = no asserts, 1 = assert on writes, 2 = assert on reads, 3 = assert on writes and reads.", nullptr);
	pConsole->Register("net_entity_graph_reject_malformed_ocs", &net_entity_graph_reject_malformed_ocs, net_entity_graph_reject_malformed_ocs, 0, "Select how to handle entities containing Object Container components that don't have a snapshot variable specifying the filename\n0: No filtering or logging\n1: Log malformed OC entities but don't reject them\n2: Log malformed OC entities and reject them\n", nullptr);
	pConsole->Register("net_enable_persistence_prototype_write", &net_enable_persistence_prototype_write, net_enable_persistence_prototype_write, 0, "Enable the network entity graph write prototype on servers", nullptr);
	pConsole->Register("net_disable_cross_shard_stow", &net_disable_cross_shard_stow, net_disable_cross_shard_stow, 0, "When enabled cross shard stow requests will be dropped before being sent to their target shard", nullptr);
	pConsole->Register("net_entity_graph_query_retries", &net_entity_graph_query_retries, net_entity_graph_query_retries, 0, "The number of times to retry a failed entity graph query. Negative values = GRPC_RETRY_INDEFINITELY", nullptr);
	pConsole->Register("net_entity_graph_query_zone_flush_limit", &net_entity_graph_query_zone_flush_limit, net_entity_graph_query_zone_flush_limit, 0, "Maximum number of zone queries that can be flushed in any given interval", nullptr);
	pConsole->Register("net_entity_graph_query_streaming_batchsize", &net_entity_graph_query_streaming_batchsize, net_entity_graph_query_streaming_batchsize, 0x4, "Batch size for streaming query result batches (0=use service default)", nullptr);
	pConsole->Register("net_entity_graph_query_parallel_processing_queue_count", &net_entity_graph_query_parallel_processing_queue_count, net_entity_graph_query_parallel_processing_queue_count, 0x4, "The number of background jobs that can run in parallel to process entity graph query responses", nullptr);
	pConsole->Register("net_entity_graph_query_parallel_processing_kick_multiplier", &net_entity_graph_query_parallel_processing_kick_multiplier, net_entity_graph_query_parallel_processing_kick_multiplier, 0x4, "The amount scalar that determines how much work needs to be available before new processing workers are kicked. \nThe calculation to determine the maximum number of workers to kick is (TotalNodesQueued / (net_entity_graph_query_parallel_processing_queue_count * net_entity_graph_query_parallel_processing_kick_multiplier))", nullptr);
	pConsole->Register("net_entity_graph_query_response_processing_max_seconds", &net_entity_graph_query_response_processing_max_seconds, net_entity_graph_query_response_processing_max_seconds, 0x4, "Limit max processing time for CEntityGraphService::ProcessResponseQueue", nullptr);
	pConsole->Register("net_entity_graph_query_universe_unstreamables_deadline", &net_entity_graph_query_universe_unstreamables_deadline, net_entity_graph_query_universe_unstreamables_deadline, 0, "The number of seconds that must pass before the request will forcibly fail. This must be greater than the expiry", nullptr);
	pConsole->Register("net_entity_graph_query_zone_hosts_deadline", &net_entity_graph_query_zone_hosts_deadline, net_entity_graph_query_zone_hosts_deadline, 0, "The number of seconds that must pass before the request will forcibly fail. This must be greater than the expiry", nullptr);
	pConsole->Register("net_entity_graph_query_streaming_group_deadline", &net_entity_graph_query_streaming_group_deadline, net_entity_graph_query_streaming_group_deadline, 0, "The number of seconds that must pass before the request will forcibly fail. This must be greater than the expiry", nullptr);
	pConsole->Register("net_entity_graph_stow_bury_expiry", &net_entity_graph_stow_bury_expiry, net_entity_graph_stow_bury_expiry, 0, "If this period (in seconds) is exceeded the entity graph will automatically fail and notify us of the expiry of our request. This must be less than the deadline", nullptr);
	pConsole->Register("net_entity_graph_stow_bury_deadline", &net_entity_graph_stow_bury_deadline, net_entity_graph_stow_bury_deadline, 0, "The number of seconds that must pass before the request will forcibly fail. This must be greater than the expiry", nullptr);
	pConsole->Register("net_entity_graph_bury_use_partitioning_key", &net_entity_graph_bury_use_partitioning_key, net_entity_graph_bury_use_partitioning_key, 0, "Selects how a bury will be partitioned based on the following values. Values greater than 2 will be treated as though they are 0\n0: No partitioning key will be used, Kafka will choose a queue round robin\n1: The EntityId will be used as the partitioning key\n2: A random GUID will be used as the partitioning key\n", nullptr);
	pConsole->Register("net_entity_graph_bury_retries", &net_entity_graph_bury_retries, net_entity_graph_bury_retries, 0, "The number of times to retry a failed entity graph bury operation. Negative values = GRPC_RETRY_INDEFINITELY", nullptr);
	pConsole->Register("net_entity_graph_bury_retry_not_found", &net_entity_graph_bury_retry_not_found, net_entity_graph_bury_retry_not_found, 0, "The number of times to retry an failed entity graph bury operation on a gRPC::StatusCode::NOT_FOUND error. Negative values means fall back on net_entity_graph_bury_retries", nullptr);
	pConsole->Register("net_entity_graph_bury_retry_failed_precondition", &net_entity_graph_bury_retry_failed_precondition, net_entity_graph_bury_retry_failed_precondition, 0, "The number of times to retry an failed entity graph bury operation on a gRPC::StatusCode::FAILED_PRECONDITION error. Negative values means fall back on net_entity_graph_bury_retries", nullptr);
	pConsole->Register("net_entity_graph_stow_retries", &net_entity_graph_stow_retries, net_entity_graph_stow_retries, 0, "The number of times to retry a failed entity graph stow operation. Negative values = GRPC_RETRY_INDEFINITELY", nullptr);
	pConsole->Register("net_entity_graph_stow_retry_not_found", &net_entity_graph_stow_retry_not_found, net_entity_graph_stow_retry_not_found, 0, "The number of times to retry an failed entity graph stow operation on a gRPC::StatusCode::NOT_FOUND error. Negative values means fall back on net_entity_graph_stow_retries", nullptr);
	pConsole->Register("net_entity_graph_stow_retry_failed_precondition", &net_entity_graph_stow_retry_failed_precondition, net_entity_graph_stow_retry_failed_precondition, 0, "The number of times to retry an failed entity graph stow operation on a gRPC::StatusCode::FAILED_PRECONDITION error. Negative values means fall back on net_entity_graph_stow_retries", nullptr);
	pConsole->Register("net_entity_graph_write_per_entity_partition_keys", &net_entity_graph_write_per_entity_partition_keys, net_entity_graph_write_per_entity_partition_keys, 0, "0=Use the item root entity id as the partition key for persistent writes, !0=Use the entity id as the partition key for persistent writes.", nullptr);
	pConsole->Register("net_entity_graph_write_debug", &net_entity_graph_write_debug, net_entity_graph_write_debug, 0, "Enable debug output for entity graph write, includes printing of the current rate limit and the current remote queue size. Defaults to 0", nullptr);
	pConsole->Register("net_entity_graph_write_debug_leak_override", &net_entity_graph_write_debug_leak_override, net_entity_graph_write_debug_leak_override, 0, "Force set the current rate limit to the provided value (in updates per second). Setting to a negative number will disable the behavior and allow natural rate limiting to continue. Defaults to -1.0f (Disabled)", nullptr);
	pConsole->Register("net_entity_graph_write_sequence_debug_check_interval", &net_entity_graph_write_sequence_debug_check_interval, net_entity_graph_write_sequence_debug_check_interval, 0, "The amount of time in seconds the current hierarchy sequence will be checked to highlight if stows/buries are not moving. Set to 0 to disable tracking. Defaults to 120.0f", nullptr);
	pConsole->Register("net_entity_graph_write_resend_interval", &net_entity_graph_write_resend_interval, net_entity_graph_write_resend_interval, 0, "The amount of time a hierarchy update can be unacked before we'll attempt to resend.", nullptr);
	pConsole->Register("net_entity_graph_write_expiry_interval", &net_entity_graph_write_expiry_interval, net_entity_graph_write_expiry_interval, 0, "The maximum amount of time a request can be in flight before entity graph will consider it invalid. Ideally this should be a smaller value than net_entity_graph_write_resend_interval so the message expires before we resend.", nullptr);
	pConsole->Register("net_entity_graph_write_use_mean_lag", &net_entity_graph_write_use_mean_lag, net_entity_graph_write_use_mean_lag, 0, "Whether or not the EG write rate limiter should make use of the aggregated lag or mean lag in rate limiting calculations. Defaults to 0(off)", nullptr);
	pConsole->Register("net_entity_graph_write_rate_multiplicative_decrease", &net_entity_graph_write_rate_multiplicative_decrease, net_entity_graph_write_rate_multiplicative_decrease, 0, "The amount the write rate will be decreased by when a problem is encountered. It must always be below one. Defaults to .8", nullptr);
	pConsole->Register("net_entity_graph_write_rate_additive_increase", &net_entity_graph_write_rate_additive_increase, net_entity_graph_write_rate_additive_increase, 0, "The amount that is added to the write query speed as long as queries are going through successfully. Defaults to 15", nullptr);
	pConsole->Register("net_entity_graph_write_max_queued", &net_entity_graph_write_max_queued, net_entity_graph_write_max_queued, 0, "The maximum number of pending writes that can be queued for sending to an entity graph front end worker. Defaults to 100", nullptr);
	pConsole->Register("net_entity_graph_write_speed_blend", &net_entity_graph_write_speed_blend, net_entity_graph_write_speed_blend, 0, "The blend factor [0, 1] used in exponentially weighted moving average of actual write speed", nullptr);
	pConsole->Register("net_entity_graph_write_rate_min_update_interval_seconds", &net_entity_graph_write_rate_min_update_interval_seconds, net_entity_graph_write_rate_min_update_interval_seconds, 0, "Minimum time in seconds that the DGS will attempt to update its send rate to entity graph", nullptr);
	pConsole->Register("net_entity_graph_write_rate_max_consumer_lag_seconds", &net_entity_graph_write_rate_max_consumer_lag_seconds, net_entity_graph_write_rate_max_consumer_lag_seconds, 0, "Maximum healthy consumer delay in seconds for entity graph mutations to sit in the message queue between entity graph's frontend and backend", nullptr);
	pConsole->Register("net_entity_graph_recently_removed_entities_buffer_size", &net_entity_graph_recently_removed_entities_buffer_size, net_entity_graph_recently_removed_entities_buffer_size, 0x4, "The length of the history of recently removed entities entity graph keeps.", nullptr);

	net_entity_graph_stream_writer_num_streams = pConsole->RegisterInt("net_entity_graph_stream_writer_num_streams", 1, 0, "Number of parallel EG streams", nullptr);
	net_entity_graph_stream_writer_report_metrics = pConsole->RegisterInt("net_entity_graph_stream_writer_report_metrics", 0, 0, "Enable Stream writer metrics.", nullptr);
	net_entity_graph_stream_writer_reconnect_min = pConsole->RegisterFloat("net_entity_graph_stream_writer_reconnect_min", 300.0f, 0, "Gracefully close and reconnect active stream after minimum of X seconds, to allow load balancing", nullptr);
	net_entity_graph_stream_writer_reconnect_max = pConsole->RegisterFloat("net_entity_graph_stream_writer_reconnect_max", 600.0f, 0, "Gracefully close and reconnect active stream after maximum of X seconds, to allow load balancing", nullptr);

	pConsole->Register("net_enable_new_player_unstow_flow", &net_enable_new_player_unstow_flow, net_enable_new_player_unstow_flow, 0x4, "Enables the new player unstow flow on DGS' that are not connected to a mesh. Disabled by defaultt", nullptr);
	pConsole->Register("net_streaming_radius_default", &net_streaming_radius_default, net_streaming_radius_default, 0, "Default streaming radius for streaming group roots in meters", nullptr);
	pConsole->Register("net_force_stream_in_mission_entities", &net_force_stream_in_mission_entities, net_force_stream_in_mission_entities, 0, "Enable a hack making mission entities always streamed in on the DGS", nullptr);
	pConsole->AddCommand("net_force_stream_in", CNetCVars::ForceStreamIn, 0x4, "Usage: net_force_stream_in <entity id/name> <enable/disable force stream in>\nEnable/disable forcibly streaming in a named entity\nOnce an entity is streamed in its entity id must be used to re-enable star-hash based streaming. 0: disable force stream in.  1: enable force stream in \n", false);

	pConsole->Register("net_unstreamable_binds_group_size", &net_unstreamable_binds_group_size, net_unstreamable_binds_group_size, 0x80, "Minimum number of unstreamable entities to group together in a single bind", nullptr);
	pConsole->Register("net_unstreamable_binds_timeslice", &net_unstreamable_binds_timeslice, net_unstreamable_binds_timeslice, 0x8, "Timeslice duration in seconds for ViewBindSolarSystemUnstreamables to spread workload across multiple frames", nullptr);
	pConsole->Register("net_view_create_player_bubble_wait", &net_view_create_player_bubble_wait, net_view_create_player_bubble_wait, 0x4, "Sets the period to wait for the player's bubble to be created", nullptr);
	pConsole->Register("net_server_clock_wait", &net_server_clock_wait, net_server_clock_wait, 0x4, "Sets the period to wait for the server clock in seconds", nullptr);
	pConsole->Register("net_view_grant_player_owned_tokens_wait_seconds", &net_view_grant_player_owned_tokens_wait_seconds, net_view_grant_player_owned_tokens_wait_seconds, 0x4, "Sets the period for the replicant to wait to assign player-owned tokens in seconds", nullptr);
	pConsole->Register("net_shard_info_wait", &net_shard_info_wait, net_shard_info_wait, 0x4, "Sets the period to wait for the shard information in seconds", nullptr);
	pConsole->Register("net_view_max_location_resolve_backoff_seconds", &net_view_max_location_resolve_backoff_seconds, net_view_max_location_resolve_backoff_seconds, 0x4, "That maximum amount of time, in seconds, between player location resolution requests during login", nullptr);
	pConsole->Register("net_solar_system_wait_seconds", &net_solar_system_wait_seconds, net_solar_system_wait_seconds, 0x4, "Sets the period to wait for the solar system entities to to exist in seconds", nullptr);
	pConsole->Register("net_setup_territories_wait_seconds", &net_setup_territories_wait_seconds, net_setup_territories_wait_seconds, 0x4, "Sets the period to wait for the territories to be setup in seconds", nullptr);
	pConsole->Register("net_current_solar_system_wait_seconds", &net_current_solar_system_wait_seconds, net_current_solar_system_wait_seconds, 0x4, "Sets the period to wait for information about the current solar system on the client in seconds", nullptr);
	pConsole->Register("net_view_solar_system_init_wait_seconds", &net_view_solar_system_init_wait_seconds, net_view_solar_system_init_wait_seconds, 0x4, "Sets the period to wait for the solar system entities to initialize in seconds", nullptr);
	pConsole->Register("net_territory_assignment_wait_seconds", &net_territory_assignment_wait_seconds, net_territory_assignment_wait_seconds, 0x4, "Sets the period to wait for territory assignment in seconds", nullptr);
	pConsole->Register("net_verify_mesh_ready_wait_seconds", &net_verify_mesh_ready_wait_seconds, net_verify_mesh_ready_wait_seconds, 0x4, "Sets the period to wait for mesh to be ready for players", nullptr);
	pConsole->Register("net_use_persistent_instanced_interior_spawning", &net_use_persistent_instanced_interior_spawning, net_use_persistent_instanced_interior_spawning, 0x80, "When players want to spawn in their home location, setting this CVar allows the spawn process to find and unstow an instanced interior which the player owns, and unstow the player within it.", nullptr);
	pConsole->Register("net_shard_activate_max_retries", &net_shard_activate_max_retries, net_shard_activate_max_retries, 0x8, "How many times to retry querying the shard status before timing out", nullptr);
	pConsole->Register("net_shard_activate_backoff", &net_shard_activate_backoff, net_shard_activate_backoff, 0x8, "Sets the shard stats query back off interval in seconds", nullptr);
	pConsole->Register("net_class_registry_wait", &net_class_registry_wait, net_class_registry_wait, 0x4, "Sets the period to wait for streamable entities in seconds", nullptr);
	pConsole->Register("net_streamable_entities_wait", &net_streamable_entities_wait, net_streamable_entities_wait, 0x4, "Sets the period to wait for streamable entities in seconds", nullptr);
	pConsole->Register("net_document_service_wait", &net_document_service_wait, net_document_service_wait, 0, "Sets the period to wait for the Entity Document Service to respond in seconds", nullptr);
	pConsole->Register("net_document_service_retry_delay", &net_document_service_retry_delay, net_document_service_retry_delay, 0, "Sets the period to wait before querying the Entity Document Service again in seconds", nullptr);
	pConsole->Register("net_document_service_retries", &net_document_service_retries, net_document_service_retries, 0, "How many times to retry a query to the Entity Document Service before giving up", nullptr);
	pConsole->Register("net_init_entity_class_registry_wait", &net_init_entity_class_registry_wait, net_init_entity_class_registry_wait, 0x8, "Sets the period to wait while populating entity class registry in seconds", nullptr);
	pConsole->Register("net_query_entity_class_registry_wait", &net_query_entity_class_registry_wait, net_query_entity_class_registry_wait, 0x8, "Sets the period to wait for entity class service query to complete in seconds", nullptr);
	pConsole->Register("net_enable_streamable_streaming_root_parents", &net_enable_streamable_streaming_root_parents, net_enable_streamable_streaming_root_parents, 0x8, "When enabled streaming group root correction logic will allow entities that are attached to streamable zone hosts to be streaming group roots", nullptr);
	pConsole->Register("net_max_parallel_async_to_game_queues", &net_max_parallel_async_to_game_queues, net_max_parallel_async_to_game_queues, 0x4, "Max number of parallel async to game queues", nullptr);
	pConsole->Register("net_tokens_assume_authority_owner", &net_tokens_assume_authority_owner, net_tokens_assume_authority_owner, 0, "0: EPreferredTokenOwner::Authority tokens will be granted by the replicant during bind, Nonzero: EPreferredTokenOwner::Authority tokens will be granted on the authority upon registration -- DO NOT USE WITH MULTIPLE GAME SERVERS", nullptr);
	pConsole->Register("net_use_territory_manager", &net_use_territory_manager, net_use_territory_manager, 0x2004, "Use Territory Manager to handle entity authority assignment", nullptr);
	pConsole->Register("net_territory_register_server_only_on_ready_for_streaming", &net_territory_register_server_only_on_ready_for_streaming, net_territory_register_server_only_on_ready_for_streaming, 0x4, "Enable the call to OnGameServerSubscription only when the server is ready for streaming: 0 (default) = Enable the execution of OnGameServerSubscription from ChangeSubscription, 1 = Disable the execution of OnGameServerSubscription from ChangeSubscription", nullptr);
	pConsole->Register("net_territory_ignore_unit_claim_labels", &net_territory_ignore_unit_claim_labels, net_territory_ignore_unit_claim_labels, 0x2004, "If enabled, the territory manager will ignore all claim labels", nullptr);
	pConsole->Register("net_enable_load_cost_calculation", &net_enable_load_cost_calculation, net_enable_load_cost_calculation, 0x2004, "Enable the calculation of the servers load balancing cost", nullptr);

	pConsole->AddCommand("net_async_disconnect_player", CNetCVars::RemoteCmdAsyncDisconnectPlayer, 0x804, "Test code to disconnect the local player using INetReplicationLayer::AsyncDisconnectPlayer called on the server", false);

	pConsole->Register("net_test_msg_bandwidth_limit", &net_test_msg_bandwidth_limit, net_test_msg_bandwidth_limit, 0x4, "Bits per second bandwidth limit on writing test messages to an individual NetworkedView", nullptr);
	pConsole->Register("net_test_msg_reliable", &net_test_msg_reliable, net_test_msg_reliable, 0x4, "0: test messages are unreliable, other: test messages are reliable", nullptr);
	pConsole->Register("net_test_msg_min_size", &net_test_msg_min_size, net_test_msg_min_size, 0x4, "The minimum number of bytes in the payload of each test message", nullptr);
	pConsole->Register("net_test_msg_max_size", &net_test_msg_max_size, net_test_msg_max_size, 0x4, "The maximum number of bytes in the payload of each test message", nullptr);
	pConsole->Register("net_properties_epsilon_position", &net_properties_epsilon_position, net_properties_epsilon_position, 0, "Distance in meters below which position differences will be ignored", nullptr);
	pConsole->Register("net_properties_epsilon_radians", &net_properties_epsilon_radians, net_properties_epsilon_radians, 0, "Angle in radians below which orientation differences will be ignored", nullptr);
	pConsole->Register("net_properties_epsilon_scale", &net_properties_epsilon_scale, net_properties_epsilon_scale, 0, "Unitless difference in scale factor below which scale differences will be ignored", nullptr);
	pConsole->Register("net_properties_epsilon_radius", &net_properties_epsilon_radius, net_properties_epsilon_radius, 0, "Radius changes in meters below which streaming group radius differences will be ignored", nullptr);
	pConsole->Register("net_properties_insane_radius_min_change", &net_properties_insane_radius_min_change, net_properties_insane_radius_min_change, 0x4, "Radius changes in meters above which the percentage change will be compared to determine whether a warning should be logged", nullptr);
	pConsole->Register("net_properties_insane_radius_min_percentage_change", &net_properties_insane_radius_min_percentage_change, net_properties_insane_radius_min_percentage_change, 0x4, "Radius changes in percent if greater when compared to the old radius will result in a radius change log", nullptr);
	pConsole->Register("net_properties_insane_radius_ignore", &net_properties_insane_radius_ignore, net_properties_insane_radius_ignore, 0x4, "0 (default) = don't ignore insane radius changes (still pass them to the RL), 1 = ignore insane radius changes and don't pass them to the RL", nullptr);
	pConsole->Register("net_end_frame_mode", &net_end_frame_mode, net_end_frame_mode, 0, "Move network's end frame update: 0 (default) = after PostUpdate, 1 = after PostAnimationUpdate", nullptr);
	pConsole->Register("net_force_write_messages", &net_force_write_messages, net_force_write_messages, 0, "Force adding all views to WriteMessages scheduler phase: 0 (default) = disabled, 1 = enabled", nullptr);

	pConsole->AddCommand("net_address_info", CmdNetAddressInfo, 0x200, "Performs name resolution on the address string parameter and outputs the corresponding network addresses\nUsage: net_address_info [<service>\"//:\"]<hostname or IP v4/6 address>[\":\"<port number>]\nNote: IP v6 addresses must be enclosed in '[' and ']'", false);
	pConsole->AddCommand("net_hostname", CmdNetHostname, 0x200, "Outputs the local hostname\nUsage: net_hostname", false);
	pConsole->AddCommand("net_interface_info", CmdNetInterfaceInfo, 0x200, "Outputs the local host's active and running network interfaces\nUsage: net_hostname", false);
}

CNetCVars::~CNetCVars()
{
	if (s_pThis == this)
	{
		s_pThis = nullptr;
	}
}

void CNetCVars::DebugRebindEntity(IConsoleCmdArgs* pArgs)
{
	EntityId entityId = 0;
	if (pArgs->GetArgCount() > 1)
	{
		entityId = std::strtoull(pArgs->GetArg(1), nullptr, 0);
		if (entityId == 0)
		{
			CryLogAlways("Invalid EntityId");
			return;
		}
	}
	if (CNetwork::s_pThis != nullptr && CNetwork::s_pThis->m_pReplicationLayer_External != nullptr)
	{
		CNetwork::s_pThis->m_pReplicationLayer_External->DebugForceRebindEntity(entityId);
	}
}

void CNetCVars::DumpModel(IConsoleCmdArgs* pArgs)
{
	const unsigned int flags = ParseArgs_DumpObjectFlag(pArgs);
	const std::vector<EntityId> entityIds = ParseArgs_EntityIdOrNameList(pArgs, 1);
	CReplicationModel* pModel = GetReplicationModel();
	if (pModel == nullptr)
	{
		return;
	}
	static const cig::static_function_name fn(__FUNCSIG__);
	CNetwork::s_pThis->m_globalLock.RLock(fn, "", true);
	pModel->NetDumpReplicatedEntities(flags, eastl::span<EntityId>(const_cast<EntityId*>(entityIds.data()), entityIds.size()));
	CNetwork::s_pThis->m_globalLock.RUnlock();
}

void CNetCVars::DumpReplicatedEntitiesToFile(IConsoleCmdArgs*)
{
	CReplicationModel* pModel = GetReplicationModel();
	if (pModel == nullptr)
	{
		return;
	}
	static const cig::static_function_name fn(__FUNCSIG__);
	CNetwork::s_pThis->m_globalLock.RLock(fn, "", true);
	pModel->NetDumpReplicatedEntitiesToFile();
	CNetwork::s_pThis->m_globalLock.RUnlock();
}

void CNetCVars::DumpConnections(IConsoleCmdArgs*)
{
	if (CNetwork::s_pThis != nullptr && CNetwork::s_pThis->m_pNub != nullptr)
	{
		CNetwork::s_pThis->m_pNub->NetDumpConnection();
	}
}

void CNetCVars::DumpPlayers(IConsoleCmdArgs*)
{
	CReplicationModel* pModel = GetReplicationModel();
	if (pModel == nullptr)
	{
		return;
	}
	static const cig::static_function_name fn(__FUNCSIG__);
	CNetwork::s_pThis->m_globalLock.RLock(fn, "", true);
	pModel->NetDumpPlayers();
	CNetwork::s_pThis->m_globalLock.RUnlock();
}

void CNetCVars::DumpTerritories(IConsoleCmdArgs*)
{
	CReplicationModel* pModel = GetReplicationModel();
	if (pModel != nullptr)
	{
		pModel->m_functorQueue.Enqueue([pModel]()
		{
			pModel->NetDumpTerritories();
		});
	}
}

void CNetCVars::DumpCurrentTerritory(IConsoleCmdArgs* pArgs)
{
	if (!CheckArgCount(pArgs, 1, 0))
	{
		return;
	}
	const EntityId entityId = ParseArg_EntityIdOrName(pArgs->GetArg(1));
	if (entityId == 0)
	{
		CryLogAlways("Unknown entity id");
		return;
	}
	CReplicationModel* pModel = GetReplicationModel();
	if (pModel != nullptr)
	{
		pModel->m_functorQueue.Enqueue([pModel, entityId]()
		{
			pModel->NetDumpCurrentTerritory(entityId);
		});
	}
}

void CNetCVars::DumpSerializedVariableStats(IConsoleCmdArgs* pArgs)
{
	const std::vector<EntityId> entityIds = ParseArgs_EntityIdOrNameList(pArgs, 1);
	CReplicationModel* pModel = GetReplicationModel();
	if (pModel == nullptr)
	{
		return;
	}
	static const cig::static_function_name fn(__FUNCSIG__);
	CNetwork::s_pThis->m_globalLock.RLock(fn, "", true);
	pModel->NetDumpSerializedVariableStats(eastl::span<EntityId>(const_cast<EntityId*>(entityIds.data()), entityIds.size()));
	CNetwork::s_pThis->m_globalLock.RUnlock();
}

void CNetCVars::DumpReplicatedEntityClassRegistry(IConsoleCmdArgs* pArgs)
{
	std::vector<unsigned int> classCrcs;
	CReplicatedEntityClassRegistry& registry = CReplicatedEntityClassRegistry::Get();
	const int argCount = pArgs->GetArgCount();
	for (int i = 1; i < argCount; ++i)
	{
		const char* szArg = pArgs->GetArg(i);
		unsigned int crc = static_cast<unsigned int>(std::strtoul(szArg, nullptr, 0));
		if (crc == 0)
		{
			const SReplicatedEntityClass& classInfo = registry.DebugFindClassByName(szArg);
			if (classInfo.m_guidCRC == 0)
			{
				CryLogAlways("Could not find the class record, please ensure that the name or CRC entered matches the one added to the replicated entity class registry");
			}
			crc = classInfo.m_guidCRC;
		}
		classCrcs.push_back(crc);
	}
	if (GetReplicationModel() != nullptr)
	{
		static const cig::static_function_name fn(__FUNCSIG__);
		CNetwork::s_pThis->m_globalLock.RLock(fn, "", true);
		registry.NetDump(eastl::span<unsigned int>(classCrcs.data(), classCrcs.size()));
		CNetwork::s_pThis->m_globalLock.RUnlock();
	}
}

void CNetCVars::DumpViewsInfo(IConsoleCmdArgs* pArgs)
{
	CReplicationModel* pModel = GetReplicationModel();
	if (pModel == nullptr)
	{
		return;
	}
	bool bFilterOutClients = false;
	std::vector<EntityId> filterIds;
	if (pArgs->GetArgCount() >= 2)
	{
		bFilterOutClients = ParseArg_Bool(pArgs->GetArg(1));
		if (!bFilterOutClients)
		{
			filterIds = ParseArgs_EntityIdOrNameList(pArgs, 1);
		}
	}

	CryStackStringT<char, 512> header;
	header.Format("%-20s %-64s %-40s %-20s %-64s", "RemoteHostType", "ChannelName", "PlayerGeid", "ConnectionIndex", "NetworkNodeId");
	CryStackStringT<char, 512> separator;
	separator.assign(192, '=');
	CryLogAlways("%s", separator.c_str());
	CryLogAlways("%s", header.c_str());
	CryLogAlways("%s", separator.c_str());

	pModel->m_functorQueue.Enqueue([pModel, bFilterOutClients, filterIds]()
	{
		CigFixedSizeFunction<32, 0, void(std::shared_ptr<IReplicationView>)> viewCallback = [bFilterOutClients, filterIds](std::shared_ptr<IReplicationView> pReplicationView)
		{
			if (bFilterOutClients && pReplicationView->GetRemoteHostType() == EHostType::Client)
			{
				return;
			}
			if (!filterIds.empty())
			{
				const EntityId playerId = pReplicationView->GetPlayerEntityId();
				if (std::find(filterIds.begin(), filterIds.end(), playerId) == filterIds.end())
				{
					return;
				}
			}
			const CryFixedStringT<37> nodeIdStr = pReplicationView->GetNetworkNodeId().ToString();
			const unsigned int connIndex = pReplicationView->GetConnectionId().GetIndex();
			const uint64_t playerGeid = pReplicationView->GetPlayerEntityId().GetValue();
			const char* szChannelName = pReplicationView->GetChannelName();
			const char* szHostType = GetHostTypeAsString(pReplicationView->GetRemoteHostType());
			CryStackStringT<char, 512> line;
			line.Format("%-20s %-64s %-40llu %-20u %-64s", szHostType, szChannelName, playerGeid, connIndex, nodeIdStr.c_str());
			CryLogAlways("%s", line.c_str());
		};
		pModel->NetDumpProcessViewCommands(eastl::span<unsigned int>(), std::move(viewCallback));
	});
}

void CNetCVars::DumpViews(IConsoleCmdArgs* pArgs)
{
	CReplicationModel* pModel = GetReplicationModel();
	if (pModel == nullptr)
	{
		return;
	}
	std::vector<unsigned int> connIndices;
	if (!ParseTargetViewConnections(pArgs, connIndices))
	{
		return;
	}
	const unsigned int flags = ParseArgs_DumpObjectFlag(pArgs);
	const std::vector<EntityId> entityIds = ParseArgs_EntityIdOrNameList(pArgs, 2);

	pModel->m_functorQueue.Enqueue([pModel, connIndices, flags, entityIds]()
	{
		std::vector<EntityId> localIds = entityIds;
		CigFixedSizeFunction<32, 0, void(std::shared_ptr<IReplicationView>)> viewCallback = [flags, localIds](std::shared_ptr<IReplicationView> pReplicationView)
		{
			pReplicationView->NetDumpReplicatedEntities(flags, eastl::span<EntityId>(const_cast<EntityId*>(localIds.data()), localIds.size()));
		};
		pModel->NetDumpProcessViewCommands(eastl::span<unsigned int>(const_cast<unsigned int*>(connIndices.data()), connIndices.size()), std::move(viewCallback));
	});
}

void CNetCVars::DumpViewSerializedVariableStats(IConsoleCmdArgs* pArgs)
{
	CReplicationModel* pModel = GetReplicationModel();
	if (pModel == nullptr)
	{
		return;
	}
	std::vector<unsigned int> connIndices;
	if (!ParseTargetViewConnections(pArgs, connIndices))
	{
		return;
	}
	const std::vector<EntityId> entityIds = ParseArgs_EntityIdOrNameList(pArgs, 2);

	pModel->m_functorQueue.Enqueue([pModel, connIndices, entityIds]()
	{
		std::vector<EntityId> localIds = entityIds;
		CigFixedSizeFunction<32, 0, void(std::shared_ptr<IReplicationView>)> viewCallback = [localIds](std::shared_ptr<IReplicationView> pReplicationView)
		{
			pReplicationView->NetDumpSerializedVariableStats(eastl::span<EntityId>(const_cast<EntityId*>(localIds.data()), localIds.size()));
		};
		pModel->NetDumpProcessViewCommands(eastl::span<unsigned int>(const_cast<unsigned int*>(connIndices.data()), connIndices.size()), std::move(viewCallback));
	});
}

void CNetCVars::DumpViewReplicatedEntityClassTotals(IConsoleCmdArgs* pArgs)
{
	CReplicationModel* pModel = GetReplicationModel();
	if (pModel == nullptr)
	{
		return;
	}
	std::vector<unsigned int> connIndices;
	if (!ParseTargetViewConnections(pArgs, connIndices))
	{
		return;
	}

	pModel->m_functorQueue.Enqueue([pModel, connIndices]()
	{
		CigFixedSizeFunction<32, 0, void(std::shared_ptr<IReplicationView>)> viewCallback = [](std::shared_ptr<IReplicationView> pReplicationView)
		{
			pReplicationView->NetDumpReplicatedEntityClassTotals();
		};
		pModel->NetDumpProcessViewCommands(eastl::span<unsigned int>(const_cast<unsigned int*>(connIndices.data()), connIndices.size()), std::move(viewCallback));
	});
}

void CNetCVars::DumpReplicatedEntityHierarchy(IConsoleCmdArgs* pArgs)
{
	if (!CheckArgCount(pArgs, 1, 0))
	{
		return;
	}
	const EntityId entityId = ParseArg_EntityIdOrName(pArgs->GetArg(1));
	if (entityId == 0)
	{
		CryLogAlways("Unknown entity id");
		return;
	}
	CReplicationModel* pModel = GetReplicationModel();
	if (pModel == nullptr)
	{
		return;
	}
	static const cig::static_function_name fn(__FUNCSIG__);
	CNetwork::s_pThis->m_globalLock.RLock(fn, "", true);
	CryLogAlways("==========================================================================");
	CryLogAlways("[NetDumpReplicatedEntityHierarchy] Start");
	CryLogAlways("==========================================================================");

	CigPODWeakPtr<const CReplicatedEntity> pRepEnt = pModel->ExternalGetReplicatedEntity(entityId);
	while (pRepEnt.IsValid())
	{
		CryStackStringT<char, 512> line = pRepEnt->FormatEntityInfoAsString();
		if (pRepEnt->HasForceStreamedInModifier() || pRepEnt->GetForceStreamedInRefCount() != 0)
		{
			CryStackStringT<char, 512> forceStr;
			forceStr.Format(", ForceStreamedInRefCount=%6u HasForceStreamedInModifier=%d", pRepEnt->GetForceStreamedInRefCount(), pRepEnt->HasForceStreamedInModifier() ? 1 : 0);
			line += forceStr;
		}
		const char* szAuthority = "NoAuthority";
		if (std::shared_ptr<IReplicationView> pAuthView = pRepEnt->GetAuthorityView().lock())
		{
			if (pAuthView->GetConnectionId() == SConnectionId::LocalGameConnectionId())
			{
				szAuthority = "LocalAuthority";
			}
			else if (pModel->GetLocalHostType() == EHostType::Replicant)
			{
				szAuthority = pAuthView->GetChannelName();
			}
			else
			{
				szAuthority = "RemoteAuthority";
			}
		}
		CryStackStringT<char, 512> authStr;
		authStr.Format(", auth=%-15s", szAuthority);
		line += authStr;
		CryLogAlways("%s", line.c_str());
		pRepEnt = pRepEnt->GetParent();
	}

	CryLogAlways("==========================================================================");
	CryLogAlways("[NetDumpReplicatedEntityHierarchy] End");
	CryLogAlways("==========================================================================");
	CNetwork::s_pThis->m_globalLock.RUnlock();
}

void CNetCVars::DumpErrorStringsToCSV(IConsoleCmdArgs* pArgs)
{
	if (!CheckArgCount(pArgs, 0, 3))
	{
		return;
	}
	ILocalizationManager* pLocManager = gEnv != nullptr && gEnv->pSystem != nullptr ? gEnv->pSystem->GetLocalizationManager() : nullptr;
	if (pLocManager == nullptr)
	{
		return;
	}

	int startCode = 10000;
	int endCode = 100000;
	char sep = ';';
	const int argCount = pArgs->GetArgCount();
	if (argCount > 1)
	{
		startCode = std::atoi(pArgs->GetArg(1));
		if (argCount > 2)
		{
			endCode = std::atoi(pArgs->GetArg(2));
			if (argCount > 3)
			{
				sep = *pArgs->GetArg(3);
			}
		}
	}

	CsvDebugFileWriter writer("%USER%/disconnection_error_strings_dump.csv", sep);
	writer.WriteField("sep=");
	writer.WriteField("");
	writer.NewLine();
	writer.WriteField("Error Code");
	writer.WriteField("Title Localization Id");
	writer.WriteField("Title Text");
	writer.WriteField("Message Localization Id");
	writer.WriteField("Message Text");
	writer.NewLine();

	CryStringT<wchar_t> titleWide;
	CryStringT<wchar_t> msgWide;
	const wchar_t replacementSep = (sep == ',') ? L';' : L',';
	for (int code = startCode; code < endCode; ++code)
	{
		const CLocIdentifier titleLoc = GetTitleFromErrorCode(code);
		const CLocIdentifier msgLoc = GetMessageFromErrorCode(code);
		if (pLocManager->LocalizeLabel(titleLoc.m_sIdentifier.c_str(), titleWide, false, nullptr, true)
			&& pLocManager->LocalizeLabel(msgLoc.m_sIdentifier.c_str(), msgWide, false, nullptr, true))
		{
			msgWide.replace(L'\n', L' ');
			msgWide.replace(static_cast<wchar_t>(sep), replacementSep);

			CryStringT<char> codeStr;
			codeStr.Format("%lld", static_cast<long long>(code));
			CryStackStringT<char, 512> titleUtf8;
			CryStackStringT<char, 512> msgUtf8;
			CryStringUtils::WStrToUTF8(titleWide.c_str(), titleUtf8);
			CryStringUtils::WStrToUTF8(msgWide.c_str(), msgUtf8);

			writer.WriteField(codeStr.c_str());
			writer.WriteField(titleLoc.m_sIdentifier.c_str());
			writer.WriteField(titleUtf8.c_str());
			writer.WriteField(msgLoc.m_sIdentifier.c_str());
			writer.WriteField(msgUtf8.c_str());
			writer.NewLine();
		}
	}
}

void CNetCVars::DumpEntityIdDistribution(IConsoleCmdArgs* pArgs)
{
	if (!CheckArgCount(pArgs, 0, 1))
	{
		return;
	}
	CReplicationModel* pModel = GetReplicationModel();
	if (pModel == nullptr)
	{
		return;
	}
	size_t bucketSize = 8;
	if (pArgs->GetArgCount() > 1)
	{
		bucketSize = std::strtoull(pArgs->GetArg(1), nullptr, 0);
		if (bucketSize == 0)
		{
			bucketSize = 1;
		}
	}
	pModel->m_functorQueue.Enqueue([pModel, bucketSize]()
	{
		pModel->NetDumpEntityIdDistribution(bucketSize);
	});
}

void CNetCVars::DumpReplicatedEntityHierarchyState(IConsoleCmdArgs* pArgs)
{
	if (!CheckArgCount(pArgs, 1, 1))
	{
		return;
	}
	const unsigned int flags = ParseArgs_DumpObjectFlag(pArgs);
	const EntityId entityId = ParseArg_EntityIdOrName(pArgs->GetArg(1));
	if (entityId == 0)
	{
		CryLogAlways("Unknown entity id");
		return;
	}
	CReplicationModel* pModel = GetReplicationModel();
	if (pModel == nullptr)
	{
		return;
	}

	static const cig::static_function_name fn(__FUNCSIG__);
	CNetwork::s_pThis->m_globalLock.RLock(fn, "", true);
	CryLogAlways("==========================================================================");
	CryLogAlways("[NetDumpReplicatedEntityHierarchyState] Start");
	CryLogAlways("==========================================================================");

	std::vector<EntityId, TempAllocator<EntityId>> entityIds;
	CigPODWeakPtr<const CReplicatedEntity> pRepEnt = pModel->ExternalGetReplicatedEntity(entityId);
	while (pRepEnt.IsValid())
	{
		entityIds.push_back(pRepEnt->GetEntityId());
		pRepEnt = pRepEnt->GetParent();
	}

	if (!entityIds.empty())
	{
		if (gEnv != nullptr && !gEnv->bIsService && gEnv->pEntitySystem != nullptr)
		{
			CryLogAlways("==========================================================================");
			CryLogAlways("[EntitySystemDumpEntity] Start");
			CryLogAlways("==========================================================================");
			for (const EntityId id : entityIds)
			{
				IEntity* pEntity = gEnv->pEntitySystem->GetEntity(id);
				if (pEntity != nullptr)
				{
					gEnv->pEntitySystem->DumpEntity(pEntity, 0xFFFFFFFFu);
				}
				else
				{
					CryLogAlways("%llu: <entity does not exist>", id.GetValue());
				}
			}
			CryLogAlways("==========================================================================");
			CryLogAlways("[EntitySystemDumpEntity] End");
			CryLogAlways("==========================================================================");
		}
		pModel->NetDumpReplicatedEntities(flags, eastl::span<EntityId>(entityIds.data(), entityIds.size()));
		CryLogAlways("==========================================================================");
		CryLogAlways("[NetDumpReplicatedEntityHierarchyState] End");
		CryLogAlways("==========================================================================");
	}
	else
	{
		CryLogAlways("Target Entity Not Found");
	}

	CNetwork::s_pThis->m_globalLock.RUnlock();
}

void CNetCVars::ReadTerritoriesConfigurationFile(IConsoleCmdArgs* pArgs)
{
	if (!CheckArgCount(pArgs, 0, 0))
	{
		return;
	}
	CReplicationModel* pModel = GetReplicationModel();
	if (pModel == nullptr)
	{
		return;
	}
	if (pModel->GetLocalHostType() != EHostType::Replicant)
	{
		CryLogAlways("This command has to be executed on a Replicant");
		return;
	}
	IConsole* pConsole = gEnv != nullptr ? gEnv->pConsole : nullptr;
	ICVar* pModeVar = pConsole != nullptr ? pConsole->GetCVar("net_use_territory_manager") : nullptr;
	if (pModeVar == nullptr || pModeVar->GetIVal() != 1)
	{
		CryLogAlways("Current Territory Manager mode is not set to ConfigurationFile");
	}
	pModel->m_functorQueue.Enqueue([pModel]()
	{
		pModel->SetupTerritories();
	});
}

void CNetCVars::WriteTerritoriesConfigurationFile(IConsoleCmdArgs* pArgs)
{
	if (!CheckArgCount(pArgs, 0, 2))
	{
		return;
	}
	CReplicationModel* pModel = GetReplicationModel();
	if (pModel == nullptr)
	{
		return;
	}
	if (pModel->GetLocalHostType() != EHostType::Replicant)
	{
		CryLogAlways("This command has to be executed on a Replicant");
		return;
	}
	bool bHasSimGroupCount = false;
	int groupCount = 0;
	CTerritoryManagerLegacy::ETerritoryMode mode = CTerritoryManagerLegacy::ETerritoryMode::PlanetsAndMoons;
	if (pArgs->GetArgCount() > 1)
	{
		groupCount = std::atoi(pArgs->GetArg(1));
		bHasSimGroupCount = true;
		if (pArgs->GetArgCount() > 2)
		{
			const int modeVal = std::atoi(pArgs->GetArg(2));
			if (modeVal < 2 || modeVal > 5)
			{
				CryLogAlways("Unsupported Territory Mode, must be 2=SolarSystems, 3=UnstreamableZoneHosts, 4=PlanetsAndMoons, 5=ZoneHosts");
				return;
			}
			mode = static_cast<CTerritoryManagerLegacy::ETerritoryMode>(modeVal);
		}
	}
	pModel->m_functorQueue.Enqueue([pModel, bHasSimGroupCount, groupCount, mode]()
	{
		if (bHasSimGroupCount)
		{
			CTerritoryManagerLegacy simulatedManager(pModel, mode);
			simulatedManager.NetDumpSimulatedConfigurationToFile(groupCount);
		}
		else
		{
			pModel->NetDumpCurrentTerritoriesConfigurationToFile();
		}
	});
}

void CNetCVars::StartDummyServers(IConsoleCmdArgs* pArgs)
{
	if (pArgs->GetArgCount() < 2)
	{
		CryLogAlways("An argument specifying the number of dummy servers to start is required");
		return;
	}
	CReplicationModel* pModel = GetReplicationModel();
	if (pModel == nullptr)
	{
		return;
	}
	if (pModel->GetLocalHostType() != EHostType::Replicant)
	{
		CryLogAlways("This command can only be executed on a Replicant");
		return;
	}
	const size_t count = std::strtoull(pArgs->GetArg(1), nullptr, 0);
	pModel->m_functorQueue.Enqueue([pModel, count]()
	{
		pModel->StartDummyServers(count);
	});
}

void CNetCVars::ForceEntityAuthority(IConsoleCmdArgs* pArgs)
{
	if (pArgs->GetArgCount() < 2)
	{
		CryLogAlways("An argument specifying the entity to change its authority is required");
		return;
	}
	if (pArgs->GetArgCount() < 3)
	{
		CryLogAlways("An argument specifying the server view to assign as authority is required");
		return;
	}
	CReplicationModel* pModel = GetReplicationModel();
	if (pModel == nullptr)
	{
		return;
	}
	if (pModel->GetLocalHostType() != EHostType::Replicant)
	{
		CryLogAlways("This command can only be executed on a Replicant");
		return;
	}
	const EntityId entityId = ParseArg_EntityIdOrName(pArgs->GetArg(1));
	if (entityId == 0)
	{
		CryLogAlways("Provided entity identifier could not be resolved");
		return;
	}
	const std::vector<unsigned int> connIndices = ParseArgs_ConnectionIndex(pArgs->GetArg(2));
	if (connIndices.empty())
	{
		CryLogAlways("Provided view connection index could not be resolved");
		return;
	}
	const unsigned int connectionIdx = connIndices.front();
	pModel->m_functorQueue.Enqueue([pModel, entityId, connectionIdx]()
	{
		pModel->DebugForceEntityAuthority(entityId, connectionIdx);
	});
}

void CNetCVars::OnInternetSimSendProfileChange(ICVar* pVar)
{
	const SInternetSimProfileEntry* pProfile = FindInternetSimProfile(pVar);
	if (pProfile == nullptr || s_pThis == nullptr)
	{
		return;
	}
	s_pThis->net_sim_send_lag_max = pProfile->fLagMax;
	s_pThis->net_sim_send_lag_min = pProfile->fLagMin;
	s_pThis->net_sim_send_lag_mode = static_cast<int>(pProfile->uLagMode);
	s_pThis->net_sim_send_lag_cycle = static_cast<int>(pProfile->uCycleLength);
	s_pThis->net_sim_send_loss_rate = pProfile->fPacketLoss;
	s_pThis->net_sim_send_loss_burst = static_cast<int>(pProfile->uBurstLength);
	s_pThis->net_sim_send_bandwidth_limit = static_cast<int>(pProfile->uBandwidthLimit);
	s_pThis->net_sim_send_bandwidth_max_delay = pProfile->fBandwidthMaxDelay;
	s_pThis->net_sim_send_wouldblock_bandwidth = static_cast<int>(pProfile->uWouldBlockBandwidth);
	s_pThis->net_sim_send_wouldblock_bytes = static_cast<int>(pProfile->uWouldBlockBytes);
}

void CNetCVars::OnInternetSimRecvProfileChange(ICVar* pVar)
{
	const SInternetSimProfileEntry* pProfile = FindInternetSimProfile(pVar);
	if (pProfile == nullptr || s_pThis == nullptr)
	{
		return;
	}
	s_pThis->net_sim_recv_lag_max = pProfile->fLagMax;
	s_pThis->net_sim_recv_lag_min = pProfile->fLagMin;
	s_pThis->net_sim_recv_lag_mode = static_cast<int>(pProfile->uLagMode);
	s_pThis->net_sim_recv_lag_cycle = static_cast<int>(pProfile->uCycleLength);
	s_pThis->net_sim_recv_loss_rate = pProfile->fPacketLoss;
	s_pThis->net_sim_recv_loss_burst = static_cast<int>(pProfile->uBurstLength);
	s_pThis->net_sim_recv_bandwidth_limit = static_cast<int>(pProfile->uBandwidthLimit);
	s_pThis->net_sim_recv_bandwidth_max_delay = pProfile->fBandwidthMaxDelay;
}

void CNetCVars::OnInternetSimLoadProfiles(ICVar* pVar)
{
	if (pVar == nullptr)
	{
		return;
	}
	const CryStringT<char> filename(pVar->GetString());
	if (filename.empty())
	{
		CryLogAlways("No filename. Please set net_sim_loadprofiles to a valid filename");
		return;
	}
	CryStringT<char> fullPath = gEnv->pCryPak->GetGameFolder();
	fullPath.append(filename);

	const XmlNodeRef pRoot = gEnv->pSystem->LoadXmlFromFile(fullPath.c_str(), false);
	if (pRoot == nullptr)
	{
		CryLogAlways("File not found or not valid XML: '%s'!", fullPath.c_str());
		return;
	}

	std::map<CryStringT<char>, SInternetSimProfileEntry> loadedProfiles;
	const int childCount = pRoot->getChildCount();
	for (int i = 0; i < childCount; ++i)
	{
		const XmlNodeRef pChild = pRoot->getChild(i);
		if (pChild == nullptr || !pChild->isTag("profile"))
		{
			continue;
		}
		SInternetSimProfileEntry entry;
		pChild->getAttr("name", entry.name);
		if (entry.name.empty())
		{
			continue;
		}
		if (const XmlNodeRef pLag = pChild->findChild("lag"))
		{
			pLag->getAttr("minLag", entry.fLagMin);
			pLag->getAttr("maxLag", entry.fLagMax);
			pLag->getAttr("lagMode", entry.uLagMode);
			pLag->getAttr("cycleLength", entry.uCycleLength);
		}
		if (const XmlNodeRef pLoss = pChild->findChild("loss"))
		{
			pLoss->getAttr("packetLoss", entry.fPacketLoss);
			pLoss->getAttr("burstLength", entry.uBurstLength);
		}
		if (const XmlNodeRef pBandwidth = pChild->findChild("bandwidth"))
		{
			pBandwidth->getAttr("limit", entry.uBandwidthLimit);
			pBandwidth->getAttr("maxDelay", entry.fBandwidthMaxDelay);
		}
		if (const XmlNodeRef pWouldBlock = pChild->findChild("wouldblock"))
		{
			pWouldBlock->getAttr("bandwidth", entry.uWouldBlockBandwidth);
			pWouldBlock->getAttr("bytes", entry.uWouldBlockBytes);
		}
		CryLogAlways("Loaded internet simulation profile: %s", entry.name.c_str());
		loadedProfiles[entry.name] = entry;
	}

	g_profiles = std::move(loadedProfiles);
	CryLogAlways("%u internet simulation profiles loaded", static_cast<unsigned int>(g_profiles.size()));
	if (s_pThis != nullptr)
	{
		if (s_pThis->net_sim_send != nullptr)
		{
			OnInternetSimSendProfileChange(s_pThis->net_sim_send);
		}
		if (s_pThis->net_sim_recv != nullptr)
		{
			OnInternetSimRecvProfileChange(s_pThis->net_sim_recv);
		}
	}
}

void CNetCVars::ResetSendProfile(ICVar*)
{
	if (s_pThis != nullptr && s_pThis->net_sim_send != nullptr)
	{
		s_pThis->net_sim_send->Set("<custom values>");
	}
}

void CNetCVars::ResetRecvProfile(ICVar*)
{
	if (s_pThis != nullptr && s_pThis->net_sim_recv != nullptr)
	{
		s_pThis->net_sim_recv->Set("<custom values>");
	}
}

void CNetCVars::TokenizeDisconnectListErrors(const char* szErrors)
{
	if (s_pThis == nullptr)
	{
		return;
	}
	s_pThis->disconnectErrorIncludeVec.clear();
	if (szErrors == nullptr || *szErrors == '\0')
	{
		return;
	}
	std::vector<CryStringT<char>> tokens;
	TokenizeString(szErrors, tokens);
	for (const CryStringT<char>& token : tokens)
	{
		errno = 0;
		char* pEnd = nullptr;
		const long parsed = std::strtol(token.c_str(), &pEnd, 10);
		if (pEnd == token.c_str() || errno != 0 || parsed <= -2147483647L || parsed >= 2147483647L)
		{
			CryLogAlways("Invalid disconnect error code provided: %ld", parsed);
		}
		else
		{
			s_pThis->disconnectErrorIncludeVec.push_back(static_cast<int>(parsed));
		}
	}
}

void CNetCVars::ForceStreamIn(IConsoleCmdArgs* pArgs)
{
	if (!CheckArgCount(pArgs, 2, 0))
	{
		return;
	}
	const EntityId entityId = ParseArg_EntityIdOrName(pArgs->GetArg(1));
	if (entityId == 0)
	{
		CryLogAlways("Unknown entity id");
		return;
	}
	const bool bEnable = ParseArg_Bool(pArgs->GetArg(2));
	CReplicationModel* pModel = GetReplicationModel();
	if (pModel == nullptr)
	{
		return;
	}
	if (pModel->GetISelectiveOCStreamingManager() == nullptr)
	{
		CryLogAlways("Force streamed in entities are currently only supported for single player");
		return;
	}
	pModel->m_functorQueue.Enqueue([pModel, entityId, bEnable]()
	{
		const CigPODWeakPtr<const CReplicatedEntity> pRepEnt = pModel->ExternalGetReplicatedEntity(entityId);
		if (pRepEnt.IsValid())
		{
			pModel->SetForceStreamIn(pRepEnt, bEnable);
		}
	});
}

void CNetCVars::RemoteCmdAsyncDisconnectPlayer(IConsoleCmdArgs* pArgs)
{
	if (!CheckArgCount(pArgs, 0, 0))
	{
		return;
	}
	if (gEnv == nullptr || !gEnv->bServer)
	{
		CryLogAlways("%s should only be called on servers or single player clients", pArgs->GetArg(0));
		return;
	}
	if (CNetwork::s_pThis == nullptr || CNetwork::s_pThis->m_pReplicationLayer_External == nullptr)
	{
		return;
	}
	const EntityId playerId = pArgs->GetInvoker();
	std::vector<SStowRequest> stowRequests;
	SStowRequest request;
	request.entityId = playerId;
	request.inventoryId = SInventoryId::PlayerInventory(playerId);
	request.traceId = STraceScope::GetTraceId();
	stowRequests.push_back(std::move(request));

	SDisconnectionInfo info(30016, "Console command %s", pArgs->GetArg(0));
	CNetwork::s_pThis->m_pReplicationLayer_External->ReleasePlayerFromShard(playerId, std::move(info), std::move(stowRequests));
}
