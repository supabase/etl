import { Brand } from '@/components/brand';
import { siteConfig } from '@/lib/site';
import { source } from '@/lib/source';
import { DocsLayout } from 'fumadocs-ui/layouts/docs';
import type { ReactNode } from 'react';

export default function DocumentationLayout({ children }: { children: ReactNode }) {
  return (
    <DocsLayout
      tree={source.getPageTree()}
      nav={{ title: <Brand />, url: '/', transparentMode: 'none' }}
      githubUrl={siteConfig.repository}
      searchToggle={{
        full: { 'aria-label': 'Search Supabase ETL documentation' },
        sm: { 'aria-label': 'Search Supabase ETL documentation' },
      }}
      themeSwitch={{ mode: 'light-dark-system' }}
      sidebar={{ collapsible: false, defaultOpenLevel: 1 }}
    >
      {children}
    </DocsLayout>
  );
}
