#include "StdAfx.h"
#include "EditorService.h"

#include "Network.h"
#include "Replication/ReplicationModel.h"

#include <CryGame/IGameFramework.h>

CEditorService::CEditorService()
{
	gEnv->pSystem->GetISystemEventDispatcher()->RegisterListener(this, "CEditorService");
}

void CEditorService::PullEditTimeBinds()
{
	if (!m_editTimeBindParams.empty())
	{
		CNetwork::Get()->GetReplicationLayer()->Create(eastl::span<SNetworkBindParams>(m_editTimeBindParams.data(), m_editTimeBindParams.size()));
		m_editTimeBindParams.clear();
	}
}

void CEditorService::OnSystemEvent(ESystemEvent event, UINT_PTR wParam, UINT_PTR lParam)
{
	if (event == ESYSTEM_EVENT_EDITOR_GAME_MODE_CHANGED)
	{
		IGameFramework* pGameFramework = gEnv->pGame->GetIGameFramework();
		if (pGameFramework->IsEditing() && wParam != 0)
		{
			CRY_ASSERT(m_editTimeBindParams.empty());
			CNetwork::Get()->GetReplicationLayer()->Editor_CloneAllBinds(m_editTimeBindParams);
		}
	}
}
