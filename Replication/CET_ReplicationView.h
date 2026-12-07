#pragma once

#include <CryNetwork/INetwork.h>

class CContextEstablisher;
class CReplicationView;
struct IReplicationModel;

class CCET_ViewChangeState : public IContextEstablishTask
{
public:
	CCET_ViewChangeState(CReplicationView* pView, EContextViewState nextState)
		: m_pView(pView)
		, m_nextState(nextState)
	{
		CRY_ASSERT(m_pView != nullptr);
	}

	virtual const char* GetName() override;
	virtual EProfiledSubsystem GetSubsystem() override { return PROFILE_NETWORK; }
	virtual CigResult<IContextEstablishTask::EResult, SDisconnectionInfo> Step(EContextViewState contextState, unsigned int numRuns, const CTimeValue& runningTime) override;

private:
	CReplicationView* m_pView;
	EContextViewState m_nextState;
};

class CCET_BindRootUnstreamables : public IContextEstablishTask
{
public:
	CCET_BindRootUnstreamables(CReplicationView* pView, bool excludeServerOnly)
		: m_pView(pView)
		, m_excludeServerOnly(excludeServerOnly)
	{
	}

	virtual const char* GetName() override;
	virtual EProfiledSubsystem GetSubsystem() override { return PROFILE_NETWORK; }
	virtual CigResult<IContextEstablishTask::EResult, SDisconnectionInfo> Step(EContextViewState contextState, unsigned int numRuns, const CTimeValue& runningTime) override;

private:
	CReplicationView* m_pView;
	bool m_excludeServerOnly;
};

class CCET_BindSolarSystemRoot : public IContextEstablishTask
{
public:
	CCET_BindSolarSystemRoot(CReplicationView* pView, bool excludeServerOnly)
		: m_pView(pView)
		, m_excludeServerOnly(excludeServerOnly)
	{
	}

	virtual const char* GetName() override;
	virtual EProfiledSubsystem GetSubsystem() override { return PROFILE_NETWORK; }
	virtual CigResult<IContextEstablishTask::EResult, SDisconnectionInfo> Step(EContextViewState contextState, unsigned int numRuns, const CTimeValue& runningTime) override;

private:
	CReplicationView* m_pView;
	bool m_excludeServerOnly;
};

class CCET_BindSolarSystemUnstreamables : public IContextEstablishTask
{
public:
	CCET_BindSolarSystemUnstreamables(CReplicationView* pView, bool excludeServerOnly)
		: m_pView(pView)
		, m_excludeServerOnly(excludeServerOnly)
	{
	}

	virtual const char* GetName() override;
	virtual EProfiledSubsystem GetSubsystem() override { return PROFILE_NETWORK; }
	virtual CigResult<IContextEstablishTask::EResult, SDisconnectionInfo> Step(EContextViewState contextState, unsigned int numRuns, const CTimeValue& runningTime) override;

private:
	CReplicationView* m_pView;
	bool m_excludeServerOnly;
};

class CCET_BindAllStreamableEntities : public IContextEstablishTask
{
public:
	CCET_BindAllStreamableEntities(CReplicationView* pView, bool excludeServerOnly)
		: m_pView(pView)
		, m_excludeServerOnly(excludeServerOnly)
	{
	}

	virtual const char* GetName() override;
	virtual EProfiledSubsystem GetSubsystem() override { return PROFILE_NETWORK; }
	virtual CigResult<IContextEstablishTask::EResult, SDisconnectionInfo> Step(EContextViewState contextState, unsigned int numRuns, const CTimeValue& runningTime) override;

private:
	CReplicationView* m_pView;
	bool m_excludeServerOnly;
};

class CCET_BindAlwaysStreamedInEntities : public IContextEstablishTask
{
public:
	CCET_BindAlwaysStreamedInEntities(CReplicationView* pView, bool excludeServerOnly)
		: m_pView(pView)
		, m_excludeServerOnly(excludeServerOnly)
	{
	}

	virtual const char* GetName() override;
	virtual EProfiledSubsystem GetSubsystem() override { return PROFILE_NETWORK; }
	virtual CigResult<IContextEstablishTask::EResult, SDisconnectionInfo> Step(EContextViewState contextState, unsigned int numRuns, const CTimeValue& runningTime) override;

private:
	CReplicationView* m_pView;
	bool m_excludeServerOnly;
};

class CCET_WaitForServerClock : public IContextEstablishTask
{
public:
	virtual const char* GetName() override;
	virtual EProfiledSubsystem GetSubsystem() override { return PROFILE_NETWORK; }
	virtual CigResult<IContextEstablishTask::EResult, SDisconnectionInfo> Step(EContextViewState contextState, unsigned int numRuns, const CTimeValue& runningTime) override;
};

class CCET_CreatePlayerStreamingBubble : public IContextEstablishTask
{
public:
	CCET_CreatePlayerStreamingBubble(IReplicationModel* pModel, CReplicationView* pView, EntityId playerId)
		: m_pModel(pModel)
		, m_pView(pView)
		, m_playerId(playerId)
	{
		CRY_ASSERT(playerId != 0);
	}

	virtual const char* GetName() override;
	virtual EProfiledSubsystem GetSubsystem() override { return PROFILE_NETWORK; }
	virtual CigResult<IContextEstablishTask::EResult, SDisconnectionInfo> Step(EContextViewState contextState, unsigned int numRuns, const CTimeValue& runningTime) override;

private:
	IReplicationModel* m_pModel;
	CReplicationView* m_pView;
	EntityId m_playerId;
};

class CCET_GrantPlayerOwnedTokens : public IContextEstablishTask
{
public:
	CCET_GrantPlayerOwnedTokens(IReplicationModel* pModel, CReplicationView* pView)
		: m_pModel(pModel)
		, m_pView(pView)
	{
	}

	virtual const char* GetName() override;
	virtual EProfiledSubsystem GetSubsystem() override { return PROFILE_NETWORK; }
	virtual CigResult<IContextEstablishTask::EResult, SDisconnectionInfo> Step(EContextViewState contextState, unsigned int numRuns, const CTimeValue& runningTime) override;

private:
	IReplicationModel* m_pModel;
	CReplicationView* m_pView;
};

void AddViewChangeStates(CContextEstablisher* pEst, CReplicationView* pView);
void AddBindRootUnstreamables(CContextEstablisher* pEst, EContextViewState state, CReplicationView* pView, bool excludeServerOnly);
void AddBindSolarSystemRoot(CContextEstablisher* pEst, EContextViewState state, CReplicationView* pView, bool excludeServerOnly);
void AddBindSolarSystemUnstreamables(CContextEstablisher* pEst, EContextViewState state, CReplicationView* pView, bool excludeServerOnly);
void AddBindAllStreamableEntities(CContextEstablisher* pEst, EContextViewState state, CReplicationView* pView, bool excludeServerOnly);
void AddBindAlwaysStreamedInEntities(CContextEstablisher* pEst, EContextViewState state, CReplicationView* pView, bool excludeServerOnly);
void AddCreatePlayerStreamingBubble(CContextEstablisher* pEst, EContextViewState state, IReplicationModel* pModel, CReplicationView* pView, EntityId playerId);
void AddGrantPlayerOwnedTokens(CContextEstablisher* pEst, EContextViewState state, IReplicationModel* pModel, CReplicationView* pView);
