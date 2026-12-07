#pragma once

#include <CryEntitySystem/IEntity.h>
#include <CryEntitySystem/IEntityComponent.h>
#include <cstdint>

struct INetworkComponentPtr_NoSpawnChecks : public TComponentPtr<IEntityComponentNetwork>
{
	using TComponentPtr<IEntityComponentNetwork>::TComponentPtr;

	explicit operator bool() const
	{
		if (m_nCompAndSalt == 0)
		{
			return false;
		}

		const SPODWeakPtrHeader* pHeader = GetPODWeakPtrHeaderFromComponentPtr(
			reinterpret_cast<const void*>(m_nCompAndSalt & 0xFFFFFFFFFFFFULL));
		const EPODWeakPtrState eState = pHeader->eState;
		if (pHeader->nSalt != ((m_nCompAndSalt >> 48) & 0xFFF) || eState == IN_DESTROY)
		{
			return false;
		}

		if (eState == IN_SHUTDOWN)
		{
			const void* pEntity = reinterpret_cast<const void*>(
				*reinterpret_cast<const uintptr_t*>((m_nCompAndSalt & 0xFFFFFFFFFFFFULL) + 8) & 0xFFFFFFFFFFFFULL);
			return IEntityPtr::AllowedToDerefInShutdown(pEntity);
		}

		return true;
	}
};
