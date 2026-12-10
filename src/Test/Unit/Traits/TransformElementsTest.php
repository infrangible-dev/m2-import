<?php

declare(strict_types=1);

/**
 * @author      Andreas Knollmann
 * @copyright   Copyright (c) 2014-2026 Softwareentwicklung Andreas Knollmann
 * @license     http://www.opensource.org/licenses/mit-license.php MIT
 */

namespace Infrangible\Import\Test\Unit\Traits;

use FeWeDev\Base\Arrays;
use FeWeDev\Base\Variables;
use Infrangible\Core\Helper\Database;
use Infrangible\Core\Helper\Instances;
use Infrangible\Import\Helper\Data;
use Infrangible\Import\Test\Unit\Model\TestImport;
use Infrangible\Import\Traits\TransformElements;
use PHPUnit\Framework\TestCase;
use Psr\Log\LoggerInterface;
use UnexpectedValueException;

/**
 * Tests transforming every source element into one transformed element.
 */
class TransformElementsTest extends TestCase
{
    /**
     * Source elements that cannot be transformed become invalid, the others are numbered without gaps.
     *
     * @return void
     */
    public function testTransformData(): void
    {
        $import = new class (
            new Arrays(new Variables()),
            new Variables(),
            $this->createStub(Database::class),
            $this->createStub(Instances::class),
            $this->createStub(Data::class),
            $this->createStub(LoggerInterface::class)
        ) extends TestImport {
            use TransformElements;

            /**
             * Returns the transformed elements of the source elements.
             *
             * @param array $sourceData
             * @phpstan-param array<int|string, mixed> $sourceData
             *
             * @return array
             * @phpstan-return array<int, array<string, mixed>>
             */
            public function transform(array $sourceData): array
            {
                return $this->transformData($sourceData);
            }

            /**
             * Returns the name in upper case; an element without name cannot be transformed.
             *
             * @param int $sourceElementNumber
             * @param array $sourceElement
             * @phpstan-param array<int|string, mixed> $sourceElement
             *
             * @return array
             * @phpstan-return array<string, mixed>
             */
            protected function transformElement(int $sourceElementNumber, array $sourceElement): array
            {
                $name = $sourceElement['name'] ?? null;

                if (! is_string($name) || $name === '') {
                    throw new UnexpectedValueException('name missing');
                }

                return ['name' => strtoupper($name)];
            }
        };

        $this->assertSame(
            [['name' => 'FIRST'], ['name' => 'THIRD']],
            $import->transform(['1' => ['name' => 'first'], 2 => ['name' => ''], 3 => ['name' => 'third'], 4 => 'x'])
        );
        $this->assertSame([2, 4], $import->getSourceInvalidElementNumbers());
    }
}
