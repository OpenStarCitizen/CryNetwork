#pragma once

#include "NetCVars.h"
#include "NetMessenger.h"
#include "NetScheduler.h"
#include "Replication/Services/ShardSupervisorClient.h"
#include "Gateway/PacketTypeMetrics.h"
#include "Socket/SocketIOManager.h"
#include "Utils/FunctorQueue.h"
#include "Utils/NetGlobalLock.h"
#include "Utils/NetTimer.h"

#include <CryCore/Memory/TempAllocator.h>
#include <CryCore/StartupConfig/StartupConfig.h>
#include <CryNetwork/INetwork.h>
#include <CrySystem/Trace/GeneralTraceContext.h>
#include <CryThreading/CigCriticalSection.h>
#include <CryThreading/CigRWLock.h>
#include <CryThreading/CigSpinLock.h>

#include <atomic>
#include <cstdint>
#include <map>
#include <memory>

class CAntiCheatClient;
class CAntiCheatServer;
class CEditorService;
class CNetNub;
class CReplicationLayer;
class CReplicationModel;
struct IGameContext;
struct IGameNub_Deprecated;
struct ISystem;
struct SSystemInitParams;

extern "C" CRYNETWORK_API INetwork* InitializeModule_CryNetwork(ISystem* pSystem, const SSystemInitParams& rInitParams);

struct SNetworkDisplayConfig : public StartupConfig::IConfig
{
public:
	StartupConfig::SValue<bool> memory_unit_bytes;
	StartupConfig::SValue<bool> memory_prefix_iec;

private:
	explicit SNetworkDisplayConfig(StartupConfig::IConfigManager* pManager);
	friend struct StartupConfig::SAutoRegisterConfig<SNetworkDisplayConfig>;
};

class alignas(32) CNetwork final : public INetwork
{
public:
	static CNetwork* Get()
	{
		return s_pThis;
	}

	static uint32_t GetThreadId()
	{
		return s_threadId;
	}

	static CNetwork* s_pThis;
	static uint32_t s_threadId;

	void Shutdown() override;
	INetNub_Deprecated* CreateNub(IGameNub_Deprecated* pGameServerNub, IGameNub_Deprecated* pGameClientNub) override;
	void CreateReplicationLayer(IGameContext* pGameContext, unsigned int flags) override;
	void DestroyReplicationLayer() override;
	CReplicationLayer* GetReplicationLayer() const override;
	void Release() override;
	void GetPerformanceStatistics(SNetworkPerformance* pSizer) override;
	SNetworkProfilingStats ReadProfilingStatistics() const override;
	void PrePhysicsUpdate() override;
	void PostUpdate() override;
	void PostAnimationUpdate() override;
	void SyncWithGame(ENetworkGameSync type) override;
	const char* GetHostName() override;
	CNetMessenger* GetMessenger() const override;
	void SendCrashInfo(const char* crashInfo) const override;
	void AddConnectionIndexReference(const SConnectionId& connectionId) override;
	void RemoveConnectionIndexReference(const SConnectionId& connectionId) override;
	std::shared_ptr<CSerializedBuffer> AllocateSharedSerializedBuffer(size_t nSizeInBytes) override;
	ITraceContext& GetTraceContext() override;
	void FilterDisconnectionInfo(const SDisconnectionInfo& disconnection) override;
	bool AllowAuthoritativeUnstreamables() const override;
	uint16_t GetDefaultServerPort() const override;
	uint16_t GetDefaultClientPort() const override;
	uint16_t GetDefaultServicePort() const override;
	uint16_t GetServerBindPort() const override;
	uint16_t GetServiceBindPort() const override;
	std::map<uint16_t, unsigned int, std::less<uint16_t>, TempAllocator<std::pair<const uint16_t, unsigned int>>> GetServicePortUsage() const override;
	std::map<uint16_t, unsigned int, std::less<uint16_t>, TempAllocator<std::pair<const uint16_t, unsigned int>>> GetGameClientPortUsage() const override;
	SNetworkNodeId GetLocalNetworkNodeId() const override;
	SNetworkNodeId GetLocalClientNetworkNodeId() const override;
	void SetLocalClientNetworkNodeId(SNetworkNodeId localClientNetworkNodeId) override;
	EntityId GetLocalClientPlayerId() const override;
	CAntiCheatClient* GetAntiCheatClient() override;
	CAntiCheatServer* GetAntiCheatServer() override;
	void SetGameVersion(const SGameHashValues& gameVersion) override;
	cig::SMemoryDisplayFormat MemoryDisplayFormat(double rawValue, cig::EMemoryDisplayUnit rawUnit) const override;

	void InitInternetSimulator();
	void SetLocalClientPlayerId(EntityId localClientPlayerId);
	CAntiCheatClient* GetAntiCheatClient_Internal();
	SGameHashValues GetGameVersion() const;
	void SetIsSavingReplicationLayer(bool saving);

	CNetGlobalLock& GetGlobalLock()
	{
		return m_globalLock;
	}

	CSocketIOManager& GetSocketManager()
	{
		return m_socketManager;
	}

	CFunctorQueue& GetIntQueue()
	{
		return m_intQueue;
	}

	CNetTimer& GetTimer()
	{
		return m_timer;
	}

	CNetScheduler& GetScheduler()
	{
		return m_scheduler;
	}

private:
	friend INetwork* ::InitializeModule_CryNetwork(ISystem* pSystem, const SSystemInitParams& rInitParams);
	friend class CReplicationModel;
	friend class CNetCVars;
	friend class CNetMessenger;

	struct SProfiling
	{
		CIGCriticalSection m_lock;
		SNetworkProfilingStats m_stats;
	};

	CNetwork();
	~CNetwork() override;

	bool Init();
	void AssignAndAsyncDeleteReplicationLayer(std::shared_ptr<CReplicationLayer>&& pOldReplicationLayer, std::shared_ptr<CReplicationLayer>&& pNewReplicationLayer);
	void DoSyncWithGame_FrameEnd();
	void ThreadLoop();
	void ThreadUpdate();
	void ThreadTimerStart();
	void ThreadTimerStop();
	void UpdateProfilingStatistics();

	CNetCVars m_cvars;
	CNetGlobalLock m_globalLock;
	cig::SpinLock m_threadJoinLock;
	std::atomic<int> m_threadQuit{ 0 };
	CTimeValue m_threadTimerCurrent;
	std::atomic<int64_t> m_threadTimerAccumulator{ 0 };
	float m_threadTimer_MT = 0.0f;
	SNetworkPerformance m_networkPerformance{};
	CFunctorQueue m_intQueue;
	CSocketIOManager m_socketManager;
	std::unique_ptr<CNetNub> m_pNub;
	CNetTimer m_timer;
	CPacketTypeMetrics m_packetMetrics;
	std::shared_ptr<CReplicationLayer> m_pReplicationLayer_External;
	std::shared_ptr<CReplicationLayer> m_pReplicationLayer_Internal;
	CFunctorQueue m_replicationLayerAssignmentAndDeletionQueue;
	std::unique_ptr<CEditorService> m_pEditorService;
	std::atomic<bool> m_forceTick{ false };
	CTimeValue m_timeNextLockedNetworkTick;
	SProfiling m_profiling;
	CGeneralTraceContext m_netTraceContext;
	CTimeValue m_lastMetricsTime;
	std::unique_ptr<CNetMessenger> m_pMessenger;
	CNetScheduler m_scheduler;
	CShardSupervisorClient m_shardSupervisorClient;
	SNetworkNodeId m_localNetworkNodeId{};
	SNetworkNodeId m_localClientNetworkNodeId{};
	EntityId m_localClientPlayerId = 0;
	bool m_bSavingReplicationLayer = false;
	bool m_bSyncWithGameInProgress = false;
	bool m_bNeedsSyncWithGameFrameEnd = false;
	CIGRWLock m_hostNameLock;
	CryStringT<char> m_hostName;
	std::unique_ptr<CAntiCheatClient> m_pAntiCheatClient;
	std::unique_ptr<CAntiCheatServer> m_pAntiCheatServer;
	CIGCriticalSection m_antiCheatClientLock;
	CIGCriticalSection m_savingGameLock;
	SGameHashValues m_gameVersion;
};

extern alignas(64) uint8_t g_networkPlacementStorage[sizeof(CNetwork)];
