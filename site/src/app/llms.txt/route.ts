import { getAgentIndex } from '@/lib/source';
import { absoluteUrl, siteConfig } from '@/lib/site';

export const revalidate = false;

export function GET() {
  const text = `# ${siteConfig.name}\n\n> ${siteConfig.description}\n\n${siteConfig.projectStatus}\n\n${getAgentIndex('##')}\n\n## Complete context\n\n- [Full documentation in one file](${absoluteUrl('/llms-full.txt')})\n- [Agent manifest](${absoluteUrl('/agents.json')})\n\n## Project\n\n- [Canonical documentation](${absoluteUrl('/')})\n- [GitHub repository](${siteConfig.repository})\n- [Managed Supabase Pipelines](${siteConfig.supabaseDocs})`;

  return new Response(text, {
    headers: { 'Content-Type': 'text/plain; charset=utf-8' },
  });
}
