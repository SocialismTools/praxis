import { type RouteObject } from 'react-router-dom';
import { LoginPage } from '../pages/auth/login-page';
import { SignUp } from '@/pages/auth/sign-up';
import { FluxerSignInPage } from '@/pages/auth/fluxer-sign-in-page';

export const authRouter: RouteObject = {
  path: '/auth',
  children: [
    {
      path: 'login',
      element: <LoginPage />,
    },
    {
      path: 'fluxer',
      element: <FluxerSignInPage />,
    },
    {
      path: 'signup',
      element: <SignUp />,
    },
    {
      path: 'signup/:token',
      element: <SignUp />,
    },
  ],
};
