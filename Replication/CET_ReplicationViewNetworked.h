#pragma once

#include <memory>

#include <CryCore/String/CryString.h>
#include <CryNetwork/INetwork.h>
#include <CrySystem/TimeValue.h>
#include <CrySystem/Trace/CigTrace.h>
#include <CigServices/Future.h>

class CContextEstablisher;
class CReplicationViewNetworked;
struct IReplicationModel;
struct IReplicationView;
struct SPlayerUnstowData;

class CCET_WaitForConnectionEstablished : public IContextEstablishTask
{
public:
	explicit CCET_WaitForConnectionEstablished(CReplicationViewNetworked* pView)
		: m_pView(pView)
	{
	}

	virtual const char* GetName() override;
	virtual EProfiledSubsystem GetSubsystem() override { return PROFILE_NETWORK; }
	virtual CigResult<IContextEstablishTask::EResult, SDisconnectionInfo> Step(EContextViewState contextState, unsigned int numRuns, const CTimeValue& runningTime) override;

private:
	CReplicationViewNetworked* m_pView;
};

class CCET_NotifyConnectionEstablished : public IContextEstablishTask
{
public:
	CCET_NotifyConnectionEstablished(IReplicationModel* pModel, CReplicationViewNetworked* pView)
		: m_pModel(pModel)
		, m_pView(pView)
	{
	}

	virtual const char* GetName() override;
	virtual EProfiledSubsystem GetSubsystem() override { return PROFILE_NETWORK; }
	virtual CigResult<IContextEstablishTask::EResult, SDisconnectionInfo> Step(EContextViewState contextState, unsigned int numRuns, const CTimeValue& runningTime) override;

private:
	IReplicationModel* m_pModel;
	CReplicationViewNetworked* m_pView;
};

class CCET_SendGameHashesForCheck : public IContextEstablishTask
{
public:
	explicit CCET_SendGameHashesForCheck(CReplicationViewNetworked* pView)
		: m_pView(pView)
	{
	}

	virtual const char* GetName() override;
	virtual EProfiledSubsystem GetSubsystem() override { return PROFILE_NETWORK; }
	virtual CigResult<IContextEstablishTask::EResult, SDisconnectionInfo> Step(EContextViewState contextState, unsigned int numRuns, const CTimeValue& runningTime) override;

private:
	CReplicationViewNetworked* m_pView;
};

class CCET_SendProcessInfo : public IContextEstablishTask
{
public:
	explicit CCET_SendProcessInfo(CReplicationViewNetworked* pView)
		: m_pView(pView)
	{
	}

	virtual const char* GetName() override;
	virtual EProfiledSubsystem GetSubsystem() override { return PROFILE_NETWORK; }
	virtual CigResult<IContextEstablishTask::EResult, SDisconnectionInfo> Step(EContextViewState contextState, unsigned int numRuns, const CTimeValue& runningTime) override;

private:
	CReplicationViewNetworked* m_pView;
};

class CCET_ShareGameContextInfo : public IContextEstablishTask
{
public:
	explicit CCET_ShareGameContextInfo(CReplicationViewNetworked* pView)
		: m_pView(pView)
	{
	}

	virtual const char* GetName() override;
	virtual EProfiledSubsystem GetSubsystem() override { return PROFILE_NETWORK; }
	virtual CigResult<IContextEstablishTask::EResult, SDisconnectionInfo> Step(EContextViewState contextState, unsigned int numRuns, const CTimeValue& runningTime) override;

private:
	CReplicationViewNetworked* m_pView;
};

class CCET_ShareShardInfo : public IContextEstablishTask
{
public:
	explicit CCET_ShareShardInfo(CReplicationViewNetworked* pView)
		: m_pView(pView)
	{
	}

	virtual const char* GetName() override;
	virtual EProfiledSubsystem GetSubsystem() override { return PROFILE_NETWORK; }
	virtual CigResult<IContextEstablishTask::EResult, SDisconnectionInfo> Step(EContextViewState contextState, unsigned int numRuns, const CTimeValue& runningTime) override;

private:
	CReplicationViewNetworked* m_pView;
};

class CCET_WaitForShardInfo : public IContextEstablishTask
{
public:
	virtual const char* GetName() override;
	virtual EProfiledSubsystem GetSubsystem() override { return PROFILE_NETWORK; }
	virtual CigResult<IContextEstablishTask::EResult, SDisconnectionInfo> Step(EContextViewState contextState, unsigned int numRuns, const CTimeValue& runningTime) override;
};

class CCET_NotifyServerReady : public IContextEstablishTask
{
public:
	virtual const char* GetName() override;
	virtual EProfiledSubsystem GetSubsystem() override { return PROFILE_NETWORK; }
	virtual CigResult<IContextEstablishTask::EResult, SDisconnectionInfo> Step(EContextViewState contextState, unsigned int numRuns, const CTimeValue& runningTime) override;
};

class CCET_SendExistingPlayerAuthority : public IContextEstablishTask
{
public:
	CCET_SendExistingPlayerAuthority(IReplicationModel* pModel, CReplicationViewNetworked* pView)
		: m_pModel(pModel)
		, m_pView(pView)
	{
	}

	virtual const char* GetName() override;
	virtual EProfiledSubsystem GetSubsystem() override { return PROFILE_NETWORK; }
	virtual CigResult<IContextEstablishTask::EResult, SDisconnectionInfo> Step(EContextViewState contextState, unsigned int numRuns, const CTimeValue& runningTime) override;

private:
	IReplicationModel* m_pModel;
	CReplicationViewNetworked* m_pView;
};

class CCET_RequestESSBindings : public IContextEstablishTask
{
public:
	explicit CCET_RequestESSBindings(CReplicationViewNetworked* pView)
		: m_pView(pView)
	{
	}

	virtual const char* GetName() override;
	virtual EProfiledSubsystem GetSubsystem() override { return static_cast<EProfiledSubsystem>(125); }
	virtual CigResult<IContextEstablishTask::EResult, SDisconnectionInfo> Step(EContextViewState contextState, unsigned int numRuns, const CTimeValue& runningTime) override;

private:
	CReplicationViewNetworked* m_pView;
};

class CCET_RequestPlayerLocation : public IContextEstablishTask
{
public:
	CCET_RequestPlayerLocation(IReplicationModel* pModel, std::shared_ptr<SPlayerUnstowData> pUnstowData)
		: m_pModel(pModel)
		, m_pUnstowData(std::move(pUnstowData))
		, m_lastQueryTimestamp(0LL)
		, m_retryCount(0)
		, m_pReceivedServiceReply(std::make_shared<bool>(false))
	{
	}

	virtual const char* GetName() override;
	virtual EProfiledSubsystem GetSubsystem() override { return PROFILE_NETWORK; }
	virtual CigResult<IContextEstablishTask::EResult, SDisconnectionInfo> Step(EContextViewState contextState, unsigned int numRuns, const CTimeValue& runningTime) override;

private:
	void QueryLocations();

	IReplicationModel* m_pModel;
	std::shared_ptr<SPlayerUnstowData> m_pUnstowData;
	CTimeValue m_lastQueryTimestamp;
	unsigned int m_retryCount;
	std::shared_ptr<bool> m_pReceivedServiceReply;
};

class CCET_ResolvePlayerLocation : public IContextEstablishTask
{
public:
	struct SRequestResult
	{
		SSpawnResolutionResult m_result;
		bool m_sent = false;
		bool m_done = false;
	};

	CCET_ResolvePlayerLocation(CReplicationViewNetworked* pView, IReplicationModel* pModel, std::shared_ptr<SPlayerUnstowData> pUnstowData);

	virtual const char* GetName() override;
	virtual EProfiledSubsystem GetSubsystem() override { return PROFILE_NETWORK; }
	virtual CigResult<IContextEstablishTask::EResult, SDisconnectionInfo> Step(EContextViewState contextState, unsigned int numRuns, const CTimeValue& runningTime) override;

private:
	CReplicationViewNetworked* m_pView;
	IReplicationModel* m_pModel;
	std::shared_ptr<SPlayerUnstowData> m_pUnstowData;
	std::shared_ptr<SRequestResult> m_pRequestResult;
	CryGUID m_locationResolutionRequestId;
	STraceId m_traceId;
	CFutureHandle m_requestFuture;
};

class CCET_VerifyMeshReadyForPlayer : public IContextEstablishTask
{
public:
	CCET_VerifyMeshReadyForPlayer(IReplicationModel* pModel, CReplicationViewNetworked* pView)
		: m_pModel(pModel)
		, m_pView(pView)
		, m_warnedUser(false)
	{
	}

	virtual const char* GetName() override;
	virtual EProfiledSubsystem GetSubsystem() override { return PROFILE_NETWORK; }
	virtual CigResult<IContextEstablishTask::EResult, SDisconnectionInfo> Step(EContextViewState contextState, unsigned int numRuns, const CTimeValue& runningTime) override;

private:
	IReplicationModel* m_pModel;
	CReplicationViewNetworked* m_pView;
	bool m_warnedUser;
};

class CCET_SendSetDebugTerritoryName : public IContextEstablishTask
{
public:
	CCET_SendSetDebugTerritoryName(IReplicationModel* pModel, CReplicationViewNetworked* pView)
		: m_pModel(pModel)
		, m_pView(pView)
	{
	}

	virtual const char* GetName() override;
	virtual EProfiledSubsystem GetSubsystem() override { return PROFILE_NETWORK; }
	virtual CigResult<IContextEstablishTask::EResult, SDisconnectionInfo> Step(EContextViewState contextState, unsigned int numRuns, const CTimeValue& runningTime) override;

private:
	IReplicationModel* m_pModel;
	CReplicationViewNetworked* m_pView;
};

class CCET_ServerReadyForStreaming : public IContextEstablishTask
{
public:
	CCET_ServerReadyForStreaming(IReplicationModel* pModel, IReplicationView* pView)
		: m_pModel(pModel)
		, m_pView(pView)
	{
	}

	virtual const char* GetName() override;
	virtual EProfiledSubsystem GetSubsystem() override { return PROFILE_NETWORK; }
	virtual CigResult<IContextEstablishTask::EResult, SDisconnectionInfo> Step(EContextViewState contextState, unsigned int numRuns, const CTimeValue& runningTime) override;

private:
	IReplicationModel* m_pModel;
	IReplicationView* m_pView;
};

class CCET_ServerStartupFinished : public IContextEstablishTask
{
public:
	CCET_ServerStartupFinished(IReplicationModel* pModel, IReplicationView* pView)
		: m_pModel(pModel)
		, m_pView(pView)
	{
	}

	virtual const char* GetName() override;
	virtual EProfiledSubsystem GetSubsystem() override { return PROFILE_NETWORK; }
	virtual CigResult<IContextEstablishTask::EResult, SDisconnectionInfo> Step(EContextViewState contextState, unsigned int numRuns, const CTimeValue& runningTime) override;

private:
	IReplicationModel* m_pModel;
	IReplicationView* m_pView;
};

void AddRequestPlayerLocation(CContextEstablisher* pEst, EContextViewState state, IReplicationModel* pModel, std::shared_ptr<SPlayerUnstowData> pUnstowData);
void AddSendSetDebugTerritoryName(CContextEstablisher* pEst, EContextViewState state, IReplicationModel* pModel, CReplicationViewNetworked* pView);
void AddServerReadyForStreaming(CContextEstablisher* pEst, EContextViewState state, IReplicationModel* pModel, IReplicationView* pView);
void AddServerStartupFinished(CContextEstablisher* pEst, EContextViewState state, IReplicationModel* pModel, IReplicationView* pView);
