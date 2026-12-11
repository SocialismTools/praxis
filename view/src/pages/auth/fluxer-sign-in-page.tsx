import { TopNav } from '@/components/nav/top-nav';
import { Button } from '@/components/ui/button';
import {
  LocalStorageKeys,
  NavigationPaths,
} from '@/constants/shared.constants';
import { useAuthStore } from '@/store/auth.store';
import { useEffect, useState } from 'react';
import { useTranslation } from 'react-i18next';
import { useNavigate } from 'react-router-dom';

/** Finishes a Fluxer sign-in: the API hands over the session token in the URL fragment */
export const FluxerSignInPage = () => {
  const { setIsLoggedIn, setAccessToken } = useAuthStore();
  const [failed, setFailed] = useState(false);
  const navigate = useNavigate();
  const { t } = useTranslation();

  useEffect(() => {
    const params = new URLSearchParams(window.location.hash.slice(1));
    window.history.replaceState(null, '', window.location.pathname);
    const token = params.get('token');
    if (!token) {
      setFailed(true);
      return;
    }
    localStorage.setItem(LocalStorageKeys.AccessToken, token);
    setAccessToken(token);
    setIsLoggedIn(true);
    navigate(NavigationPaths.Root, { replace: true });
  }, [navigate, setAccessToken, setIsLoggedIn]);

  if (!failed) {
    return null;
  }

  return (
    <>
      <TopNav />
      <div className="flex h-full flex-col items-center justify-center gap-4 p-4">
        <p>{t('auth.errors.fluxerSignInFailed')}</p>
        <Button asChild>
          <a href="/api/auth/fluxer?interactive=1">
            {t('auth.actions.signInWithFluxer')}
          </a>
        </Button>
      </div>
    </>
  );
};
