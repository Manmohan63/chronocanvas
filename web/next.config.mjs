/** @type {import('next').NextConfig} */
const isGitHubPages = process.env.GITHUB_PAGES === 'true';
const basePath = isGitHubPages ? '/chronocanvas' : (process.env.NEXT_PUBLIC_BASE_PATH || '');

const nextConfig = {
  reactStrictMode: true,
  ...(isGitHubPages
    ? {
        output: 'export',
        basePath,
        assetPrefix: basePath,
        trailingSlash: true,
        images: {
          unoptimized: true,
        },
      }
    : {}),
  env: {
    NEXT_PUBLIC_BASE_PATH: basePath,
    NEXT_PUBLIC_SERVERLESS_MODE: isGitHubPages ? 'true' : (process.env.NEXT_PUBLIC_SERVERLESS_MODE || 'false'),
  },
};

export default nextConfig;
