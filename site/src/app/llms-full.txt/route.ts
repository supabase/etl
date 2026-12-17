import { getAgentPageGroups, getLLMText } from '@/lib/source';
import { absoluteUrl, siteConfig } from '@/lib/site';

export const revalidate = false;

export async function GET() {
  const orderedPages = getAgentPageGroups().flatMap(({ pages }) => pages);
  const pages = await Promise.all(orderedPages.map(getLLMText));
  const preamble = `# ${siteConfig.name} Documentation

[Documentation](${absoluteUrl('/')}) · [GitHub](${siteConfig.repository})`;

  return new Response([preamble, ...pages].join('\n\n---\n\n'), {
    headers: { 'Content-Type': 'text/plain; charset=utf-8' },
  });
}
